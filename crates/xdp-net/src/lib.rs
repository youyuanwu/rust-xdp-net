//! Queue-local AF_XDP copy-mode packet I/O with bounded frame ownership.
//!
//! These sockets install libxdp's redirect program. Use dedicated test interfaces,
//! not interfaces carrying the host's network connection. The userspace IPv4
//! address must not be assigned to Linux. Running requires AF_XDP/BPF privileges.
//!
//! Enable `tokio` for `XdpApp`, which runs a reactor and Tokio LocalSet per
//! queue. TCP streams implement [`futures_io::AsyncRead`] and
//! [`futures_io::AsyncWrite`]; keep sockets on their owning worker.
//!
//! # TCP server
//!
//! A sequential echo server on queue zero:
//!
//! ```no_run
//! # #[cfg(feature = "tokio")]
//! # fn main() -> anyhow::Result<()> {
//! use futures_util::io::{AsyncReadExt, AsyncWriteExt};
//! use xdp_net::{XdpApp, tcp::{TcpListener, TcpOptions}};
//!
//! XdpApp::new("dedicated0", "192.0.2.2/24".parse().unwrap())
//!     .run(|worker| async move {
//!         let mut listener =
//!             TcpListener::bind(&worker.reactor, 8000, 8, TcpOptions::default())?;
//!         loop {
//!             let mut stream = listener.accept().await?;
//!             let mut buffer = [0; 1024];
//!             loop {
//!                 let n = stream.read(&mut buffer).await?;
//!                 if n == 0 {
//!                     break;
//!                 }
//!                 stream.write_all(&buffer[..n]).await?;
//!             }
//!             stream.close().await?;
//!         }
//!     })
//! # }
//! # #[cfg(not(feature = "tokio"))]
//! # fn main() {}
//! ```
//!
//! # TCP client
//!
//! Run on a separate dedicated interface/host with its own userspace address:
//!
//! ```no_run
//! # #[cfg(feature = "tokio")]
//! # fn main() -> anyhow::Result<()> {
//! use futures_util::io::{AsyncReadExt, AsyncWriteExt};
//! use xdp_net::{XdpApp, tcp::{TcpOptions, TcpStream}};
//!
//! XdpApp::new("dedicated0", "192.0.2.3/24".parse().unwrap())
//!     .run(|worker| async move {
//!         let mut stream = TcpStream::connect(
//!             &worker.reactor, "192.0.2.2:8000".parse()?, TcpOptions::default(),
//!         ).await?;
//!         stream.write_all(b"hello").await?;
//!         let mut reply = [0; 5];
//!         stream.read_exact(&mut reply).await?;
//!         assert_eq!(&reply, b"hello");
//!         stream.close().await?;
//!         drop(stream);
//!         while worker.reactor.socket_count() != 0 {
//!             tokio::task::yield_now().await;
//!         }
//!         Ok(())
//!     })
//! # }
//! # #[cfg(not(feature = "tokio"))]
//! # fn main() {}
//! ```

#[cfg(feature = "tokio")]
pub mod app;
pub mod arp;
#[cfg(feature = "tokio")]
pub mod bridge;
mod device;
mod interface;
mod ports;
mod protocol;
mod rss;
pub mod runtime;
pub mod tcp;
pub mod udp;

#[cfg(feature = "tokio")]
pub use app::{QueueStats, ShutdownHandle, WorkerContext, XdpApp};
pub use arp::ArpQueue;
pub use device::XdpDevice;
pub use runtime::PollMode;
#[cfg(feature = "tokio")]
pub use runtime::TokioRuntime;

use std::{collections::VecDeque, io};

use anyhow::{Context, Result, ensure};
use interface::{InterfaceIdentity, InterfaceQuery};
use xsk_rs::{
    CompQueue, FillQueue, FrameDesc, RxQueue, Socket, TxQueue, Umem,
    config::{BindFlags, SocketConfig, UmemConfig, XdpFlags},
    umem::frame::{Data, DataMut},
};

pub use xsk_rs::socket::XdpStatistics;

/// Default frame count in each of the disjoint RX and TX pools.
pub const POOL_SIZE: usize = 512;
/// Default descriptor count in each kernel ring.
pub const RING_SIZE: usize = 256;
// Ring capacity absorbs bursts; it must not set the cooperative polling budget.
const POLL_BATCH: usize = 16;
/// Maximum untagged Ethernet frame length, excluding FCS.
pub const MAX_PACKET_SIZE: usize = 1514;

/// Per-queue resources. RX/fill and TX/completion each share a descriptor count.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QueueConfig {
    /// Number of descriptors in each of the RX and fill rings.
    pub rx_descriptors: u16,
    /// Number of descriptors in each of the TX and completion rings.
    pub tx_descriptors: u16,
    /// UMEM frames reserved for receive, at least `rx_descriptors`.
    pub rx_frames: u32,
    /// UMEM frames reserved for transmit, at least `tx_descriptors`.
    pub tx_frames: u32,
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            rx_descriptors: RING_SIZE as u16,
            tx_descriptors: RING_SIZE as u16,
            rx_frames: POOL_SIZE as u32,
            tx_frames: POOL_SIZE as u32,
        }
    }
}

impl QueueConfig {
    fn validate(self) -> Result<u32> {
        for (direction, descriptors, frames) in [
            ("RX", self.rx_descriptors, self.rx_frames),
            ("TX", self.tx_descriptors, self.tx_frames),
        ] {
            ensure!(
                descriptors.is_power_of_two(),
                "{direction} descriptors must be a nonzero power of two"
            );
            ensure!(
                frames >= u32::from(descriptors),
                "{direction} frames must cover the descriptor ring"
            );
        }
        let total = self
            .rx_frames
            .checked_add(self.tx_frames)
            .context("UMEM frame count overflow")?;
        let frame_size = UmemConfig::default().frame_size().get() as usize;
        ensure!(
            total as usize <= isize::MAX as usize / frame_size,
            "UMEM size overflow"
        );
        Ok(total)
    }
}

/// Explicit XDP attachment mode. Neither variant permits automatic fallback.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum XdpMode {
    /// Attach XDP through the kernel's generic socket buffer path.
    Generic,
    /// Request driver-level XDP attachment without falling back to generic mode.
    Native,
}

impl XdpMode {
    fn flags(self) -> XdpFlags {
        match self {
            Self::Generic => XdpFlags::XDP_FLAGS_SKB_MODE,
            Self::Native => XdpFlags::XDP_FLAGS_DRV_MODE,
        }
    }

    fn other(self) -> Self {
        match self {
            Self::Generic => Self::Native,
            Self::Native => Self::Generic,
        }
    }
}

fn program_id(ifindex: u32, mode: XdpMode) -> Result<u32> {
    let mut id = 0;
    // SAFETY: id is writable for this synchronous query; no program is modified.
    let result = unsafe {
        libxdp_sys::bpf_xdp_query_id(ifindex.try_into()?, mode.flags().bits() as i32, &mut id)
    };
    if result != 0 {
        return Err(io::Error::from_raw_os_error(-result)).context("query XDP attachment");
    }
    Ok(id)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    RxRefill,
    RxKernel,
    RxReady,
    RxBorrowed,
    TxFree,
    TxReserved,
    TxPending,
    TxKernel,
}

/// Ownership accounting, including frames whose completions are not yet consumed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FrameCounts {
    /// Recycled RX frames waiting to be posted to the fill ring.
    pub rx_refill: usize,
    /// Frames posted to the kernel whose RX descriptors have not been consumed.
    pub rx_kernel: usize,
    /// Received frames queued locally for delivery.
    pub rx_ready: usize,
    /// Frames held by live receive tokens.
    pub rx_borrowed: usize,
    /// TX frames available for reservation.
    pub tx_free: usize,
    /// Frames reserved by transmit tokens but not yet queued.
    pub tx_reserved: usize,
    /// Queued frames awaiting submission to the TX ring.
    pub tx_pending: usize,
    /// Submitted frames whose completion has not yet been consumed.
    pub tx_in_flight: usize,
}

/// Cumulative application-side queue activity.
#[derive(Clone, Copy, Debug, Default)]
pub struct Counters {
    /// Frames committed by the application for transmission.
    pub tx_queued: u64,
    /// Frames submitted to the kernel through the TX ring.
    pub tx_submitted: u64,
    /// TX frames reclaimed from the completion ring.
    pub tx_completed: u64,
    /// Frames taken from the RX ring into the local receive queue.
    pub rx_received: u64,
}

struct Pool {
    states: Vec<State>,
    rx_capacity: usize,
    rx_kernel: usize,
    tx_in_flight: usize,
    frame_size: usize,
    rx_refill: Vec<usize>,
    rx_ready: VecDeque<usize>,
    tx_free: Vec<usize>,
    tx_pending: VecDeque<usize>,
}

impl Pool {
    fn new(frame_size: usize, rx: usize, tx: usize) -> Self {
        let mut states = vec![State::RxRefill; rx + tx];
        states[rx..].fill(State::TxFree);
        Self {
            states,
            rx_capacity: rx,
            rx_kernel: 0,
            tx_in_flight: 0,
            frame_size,
            rx_refill: (0..rx).collect(),
            rx_ready: VecDeque::with_capacity(rx),
            tx_free: (rx..rx + tx).collect(),
            tx_pending: VecDeque::with_capacity(tx),
        }
    }

    fn claim(
        &mut self,
        addr: usize,
        length: usize,
        options: u32,
        from: State,
        to: State,
    ) -> Result<usize> {
        ensure!(
            options == 0,
            "multi-buffer/unknown descriptor options: {options:#x}"
        );
        ensure!(
            addr < self.states.len() * self.frame_size,
            "descriptor address {addr} is outside this UMEM"
        );
        ensure!(
            length <= MAX_PACKET_SIZE && length <= self.frame_size - addr % self.frame_size,
            "descriptor length {length} crosses a frame boundary or exceeds the Ethernet limit"
        );
        let index = addr / self.frame_size;
        ensure!(
            self.states[index] == from,
            "unexpected ownership for frame {index}: {:?}, expected {from:?}",
            self.states[index]
        );
        self.states[index] = to;
        Ok(index)
    }

    fn reserve_pair(&mut self) -> Option<(usize, usize)> {
        let (&rx_index, &tx_index) = (self.rx_ready.front()?, self.tx_free.last()?);
        self.rx_ready.pop_front();
        self.tx_free.pop();
        self.states[rx_index] = State::RxBorrowed;
        self.states[tx_index] = State::TxReserved;
        Some((rx_index, tx_index))
    }

    fn counts(&self) -> FrameCounts {
        let rx_refill = self.rx_refill.len();
        let rx_ready = self.rx_ready.len();
        let tx_free = self.tx_free.len();
        let tx_pending = self.tx_pending.len();
        // Frames not in a userspace queue or owned by the kernel are leased.
        FrameCounts {
            rx_refill,
            rx_ready,
            rx_kernel: self.rx_kernel,
            rx_borrowed: self.rx_capacity - rx_refill - rx_ready - self.rx_kernel,
            tx_free,
            tx_pending,
            tx_in_flight: self.tx_in_flight,
            tx_reserved: self.states.len()
                - self.rx_capacity
                - tx_free
                - tx_pending
                - self.tx_in_flight,
        }
    }

    #[cfg(any(feature = "tokio", test))]
    fn audit_counts(&self) -> FrameCounts {
        let mut counts = FrameCounts::default();
        for state in &self.states {
            match state {
                State::RxRefill => counts.rx_refill += 1,
                State::RxKernel => counts.rx_kernel += 1,
                State::RxReady => counts.rx_ready += 1,
                State::RxBorrowed => counts.rx_borrowed += 1,
                State::TxFree => counts.tx_free += 1,
                State::TxReserved => counts.tx_reserved += 1,
                State::TxPending => counts.tx_pending += 1,
                State::TxKernel => counts.tx_in_flight += 1,
            }
        }
        counts
    }
}

struct RxLease<'a> {
    index: usize,
    state: &'a mut State,
    refill: &'a mut Vec<usize>,
}

impl Drop for RxLease<'_> {
    fn drop(&mut self) {
        *self.state = State::RxRefill;
        self.refill.push(self.index);
    }
}

/// An exclusively borrowed received packet, recycled on drop, including unwinding.
///
/// The bytes cannot outlive this token. Holding it also prevents advancing or
/// dropping its socket, so the kernel cannot regain ownership while it is read.
pub struct ReceivedFrame<'a> {
    data: Data<'a>,
    _lease: RxLease<'a>,
}

impl ReceivedFrame<'_> {
    /// Borrow the received Ethernet bytes without copying.
    pub fn bytes(&self) -> &[u8] {
        self.data.contents()
    }
}

struct TxLease<'a> {
    index: usize,
    state: &'a mut State,
    free: &'a mut Vec<usize>,
    pending: &'a mut VecDeque<usize>,
    queued: &'a mut u64,
    committed: bool,
}

impl TxLease<'_> {
    fn commit(&mut self) {
        *self.state = State::TxPending;
        self.pending.push_back(self.index);
        *self.queued += 1;
        self.committed = true;
    }
}

impl Drop for TxLease<'_> {
    fn drop(&mut self) {
        if !self.committed {
            *self.state = State::TxFree;
            self.free.push(self.index);
        }
    }
}

/// A reserved TX buffer and pending-queue slot. Unused tokens return both on drop.
pub struct TransmitFrame<'a> {
    data: DataMut<'a>,
    lease: TxLease<'a>,
}

impl TransmitFrame<'_> {
    /// Fill and commit a packet without an intermediate allocation or copy.
    ///
    /// # Panics
    ///
    /// Panics if `length` is outside the advertised Ethernet frame limits.
    /// If `fill` panics, the reserved frame is returned without submitting it.
    pub fn write<R>(mut self, length: usize, fill: impl FnOnce(&mut [u8]) -> R) -> R {
        assert!(
            (14..=MAX_PACKET_SIZE).contains(&length),
            "TX token length must fit the advertised Ethernet frame limits"
        );
        self.data.cursor().set_pos(length);
        let result = fill(self.data.contents_mut());
        self.lease.commit();
        result
    }
}

/// One queue-bound AF_XDP socket with separate fixed-capacity RX/TX frame pools.
///
/// Call [`Self::progress`] repeatedly to submit pending packets, reclaim TX
/// completions, receive descriptors, and replenish RX buffers. No method blocks
/// waiting for packets. Packet processing does not allocate after construction.
pub struct PacketSocket {
    config: QueueConfig,
    umem: Umem,
    tx: TxQueue,
    rx: RxQueue,
    fill: FillQueue,
    completion: CompQueue,
    descriptors: Vec<FrameDesc>,
    pool: Pool,
    counters: Counters,
    stopped: bool,
    identity: InterfaceIdentity,
}

impl PacketSocket {
    /// Attach generic XDP and bind in copy mode. Never replaces an existing program.
    ///
    /// Requires suitable network/BPF privileges. Do not use on active host interfaces:
    /// libxdp's default program redirects their queue-zero ingress into this socket.
    pub fn open(interface: &str) -> Result<Self> {
        Self::open_on_queue(interface, 0, XdpMode::Generic)
    }

    /// Bind an explicit queue in copy mode, reusing libxdp's redirect program.
    ///
    /// Only use dedicated interfaces. An existing attachment in the other mode
    /// is rejected; queue and mode failures never fall back to another selection.
    pub fn open_on_queue(interface: &str, queue_id: u32, mode: XdpMode) -> Result<Self> {
        Self::open_with_config(interface, queue_id, mode, QueueConfig::default())
    }

    /// Open a dedicated queue with explicit descriptor counts and frame pools.
    pub fn open_with_config(
        interface: &str,
        queue_id: u32,
        mode: XdpMode,
        config: QueueConfig,
    ) -> Result<Self> {
        let total = config.validate()?;
        let query = InterfaceQuery::open(interface).context("look up interface")?;
        let ifindex = query.identity.index;
        ensure!(
            program_id(ifindex, mode.other())? == 0,
            "interface {interface} already has an XDP attachment in a different mode"
        );
        let name = interface.parse().context("invalid interface name")?;
        let rx_size = u32::from(config.rx_descriptors).try_into()?;
        let tx_size = u32::from(config.tx_descriptors).try_into()?;
        let umem_config = UmemConfig::builder()
            .fill_queue_size(rx_size)
            .comp_queue_size(tx_size)
            .build()?;
        let socket_config = SocketConfig::builder()
            .rx_queue_size(rx_size)
            .tx_queue_size(tx_size)
            .xdp_flags(mode.flags() | XdpFlags::XDP_FLAGS_UPDATE_IF_NOEXIST)
            .bind_flags(BindFlags::XDP_COPY | BindFlags::XDP_USE_NEED_WAKEUP)
            .build();
        let (umem, descriptors) = Umem::new(umem_config, total.try_into()?, false)
            .context("create UMEM (run the binary with sudo, not cargo)")?;
        // SAFETY: this UMEM is fresh and is never shared with another socket.
        let (tx, rx, queues) = unsafe { Socket::new(socket_config, &umem, &name, queue_id) }
            .with_context(|| {
                format!("bind AF_XDP socket to {interface} queue {queue_id} in {mode:?} mode")
            })?;
        ensure!(
            program_id(ifindex, mode)? != 0,
            "requested {mode:?} XDP attachment is missing on {interface}"
        );
        let (fill, completion) = queues.context("fill/completion queues missing")?;
        let mut socket = Self {
            config,
            umem,
            tx,
            rx,
            fill,
            completion,
            descriptors,
            pool: Pool::new(
                umem_config.frame_size().get() as usize,
                config.rx_frames as usize,
                config.tx_frames as usize,
            ),
            counters: Counters::default(),
            stopped: false,
            identity: query.identity,
        };
        socket.refill(config.rx_descriptors.into());
        socket.progress()?;
        Ok(socket)
    }

    /// Assigned per-queue capacities, independent of the polling batch size.
    pub fn config(&self) -> QueueConfig {
        self.config
    }

    pub(crate) fn interface_identity(&self) -> InterfaceIdentity {
        self.identity
    }

    fn readiness_fd(&self) -> Result<std::os::fd::BorrowedFd<'_>> {
        use std::os::fd::{AsRawFd, BorrowedFd};

        // SAFETY: xsk-rs owns the socket throughout this borrow.
        let fd = unsafe { BorrowedFd::borrow_raw(self.rx.fd().as_raw_fd()) };
        let nonblocking: libc::c_int = 1;
        // SAFETY: FIONBIO reads one int and the fd is live. The queue
        // only uses nonblocking kicks and ring I/O.
        if unsafe { libc::ioctl(fd.as_raw_fd(), libc::FIONBIO, &nonblocking) } < 0 {
            return Err(io::Error::last_os_error()).context("set AF_XDP nonblocking");
        }
        Ok(fd)
    }

    /// Copy a packet into a free TX frame and queue it for submission.
    ///
    /// `false` means bounded backpressure: no frame was queued. Completion draining
    /// occurs only in [`Self::progress`], never implicitly here.
    pub fn try_send(&mut self, packet: &[u8]) -> Result<bool> {
        ensure!(!self.stopped, "socket stopped after an earlier I/O error");
        ensure!(
            (14..=MAX_PACKET_SIZE).contains(&packet.len()),
            "Ethernet packet length must be between 14 and {MAX_PACKET_SIZE}"
        );
        let Some(frame) = self.transmit()? else {
            return Ok(false);
        };
        frame.write(packet.len(), |buffer| buffer.copy_from_slice(packet));
        Ok(true)
    }

    /// Reserve a TX token, or return `None` when all TX frames are owned elsewhere.
    pub fn transmit(&mut self) -> Result<Option<TransmitFrame<'_>>> {
        ensure!(!self.stopped, "socket stopped after an earlier I/O error");
        let Some(index) = self.pool.tx_free.pop() else {
            return Ok(None);
        };
        self.pool.states[index] = State::TxReserved;
        // SAFETY: the reserved frame is TX-only and no longer in the free pool.
        let data = unsafe { self.umem.data_mut(&mut self.descriptors[index]) };
        Ok(Some(TransmitFrame {
            data,
            lease: TxLease {
                index,
                state: &mut self.pool.states[index],
                free: &mut self.pool.tx_free,
                pending: &mut self.pool.tx_pending,
                queued: &mut self.counters.tx_queued,
                committed: false,
            },
        }))
    }

    fn receive_pair(&mut self) -> Result<Option<(ReceivedFrame<'_>, TransmitFrame<'_>)>> {
        ensure!(!self.stopped, "socket stopped after an earlier I/O error");
        let Some((rx_index, tx_index)) = self.pool.reserve_pair() else {
            return Ok(None);
        };
        let split = self.pool.rx_capacity;
        let (rx_states, tx_states) = self.pool.states.split_at_mut(split);
        let (rx_descs, tx_descs) = self.descriptors.split_at_mut(split);
        // SAFETY: RX is validated and userspace-owned; TX is reserved. The pools are disjoint.
        let (rx_data, tx_data) = unsafe {
            (
                self.umem.data(&rx_descs[rx_index]),
                self.umem.data_mut(&mut tx_descs[tx_index - split]),
            )
        };
        Ok(Some((
            ReceivedFrame {
                data: rx_data,
                _lease: RxLease {
                    index: rx_index,
                    state: &mut rx_states[rx_index],
                    refill: &mut self.pool.rx_refill,
                },
            },
            TransmitFrame {
                data: tx_data,
                lease: TxLease {
                    index: tx_index,
                    state: &mut tx_states[tx_index - split],
                    free: &mut self.pool.tx_free,
                    pending: &mut self.pool.tx_pending,
                    queued: &mut self.counters.tx_queued,
                    committed: false,
                },
            },
        )))
    }

    /// Borrow the next received packet. Dropping the token makes it refillable.
    pub fn receive(&mut self) -> Result<Option<ReceivedFrame<'_>>> {
        ensure!(!self.stopped, "socket stopped after an earlier I/O error");
        let Some(index) = self.pool.rx_ready.pop_front() else {
            return Ok(None);
        };
        self.pool.states[index] = State::RxBorrowed;
        // SAFETY: progress validated this RX descriptor, and its frame is userspace-owned.
        let data = unsafe { self.umem.data(&self.descriptors[index]) };
        Ok(Some(ReceivedFrame {
            data,
            _lease: RxLease {
                index,
                state: &mut self.pool.states[index],
                refill: &mut self.pool.rx_refill,
            },
        }))
    }

    /// Perform one bounded, nonblocking round of queue maintenance.
    ///
    /// On error the socket is stopped; dropping it releases its resources. In
    /// particular, a failed wakeup never returns already-submitted frames to TX free.
    pub fn progress(&mut self) -> Result<()> {
        ensure!(!self.stopped, "socket stopped after an earlier I/O error");
        if let Err(error) = self.progress_inner() {
            self.stopped = true;
            return Err(error);
        }
        Ok(())
    }

    fn refill(&mut self, limit: usize) {
        for _ in 0..limit {
            let Some(&index) = self.pool.rx_refill.last() else {
                break;
            };
            // SAFETY: this frame is RX-only and is not borrowed or submitted elsewhere.
            if unsafe { self.fill.produce_one(&self.descriptors[index]) } == 0 {
                break;
            }
            self.pool.rx_refill.pop();
            self.pool.states[index] = State::RxKernel;
            self.pool.rx_kernel += 1;
        }
    }

    fn progress_inner(&mut self) -> Result<()> {
        let mut scratch = [self.descriptors[0]; POLL_BATCH];
        // SAFETY: scratch describes this UMEM; consumption only overwrites descriptors.
        let completed = unsafe { self.completion.consume(&mut scratch) };
        for desc in &scratch[..completed] {
            let index = self
                .pool
                .claim(desc.addr(), 0, 0, State::TxKernel, State::TxFree)?;
            self.pool.tx_free.push(index);
            self.pool.tx_in_flight -= 1;
            self.counters.tx_completed += 1;
        }

        self.refill(POLL_BATCH);
        if self.fill.needs_wakeup() {
            self.rx.poll(0).context("wake RX socket")?;
        }

        for _ in 0..POLL_BATCH {
            let Some(&index) = self.pool.tx_pending.front() else {
                break;
            };
            // SAFETY: this frame is exclusively owned by the pending TX queue.
            if unsafe { self.tx.produce_one(&self.descriptors[index]) } == 0 {
                break;
            }
            self.pool.tx_pending.pop_front();
            self.pool.states[index] = State::TxKernel;
            self.pool.tx_in_flight += 1;
            self.counters.tx_submitted += 1;
        }
        if self.tx.needs_wakeup() {
            self.tx.wakeup().context("wake TX socket")?;
        }

        // SAFETY: scratch belongs to this socket's UMEM; only returned descriptors are used.
        let received = unsafe { self.rx.consume(&mut scratch) };
        for desc in &scratch[..received] {
            let index = self.pool.claim(
                desc.addr(),
                desc.lengths().data(),
                desc.options(),
                State::RxKernel,
                State::RxReady,
            )?;
            self.descriptors[index] = *desc;
            self.pool.rx_kernel -= 1;
            self.pool.rx_ready.push_back(index);
            self.counters.rx_received += 1;
        }
        Ok(())
    }

    /// Inspect ownership in constant time without exposing raw descriptors.
    pub fn frame_counts(&self) -> FrameCounts {
        self.pool.counts()
    }

    /// Inspect cumulative application-side activity.
    pub fn counters(&self) -> Counters {
        self.counters
    }

    /// Read kernel drop, ring-pressure, and invalid-descriptor counters.
    pub fn kernel_statistics(&self) -> Result<XdpStatistics> {
        self.rx
            .fd()
            .xdp_statistics()
            .context("read AF_XDP statistics")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pool() -> Pool {
        Pool::new(4096, POOL_SIZE, POOL_SIZE)
    }

    #[test]
    fn asymmetric_pools_account_for_queued_kernel_and_leased_frames() {
        let mut pool = Pool::new(4096, 3, 5);
        let ready = pool.rx_refill.pop().unwrap();
        pool.states[ready] = State::RxReady;
        pool.rx_ready.push_back(ready);
        pool.states[pool.rx_refill.pop().unwrap()] = State::RxKernel;
        pool.rx_kernel += 1;
        pool.states[pool.tx_free.pop().unwrap()] = State::TxKernel;
        pool.tx_in_flight += 1;
        let pending = pool.tx_free.pop().unwrap();
        pool.states[pending] = State::TxPending;
        pool.tx_pending.push_back(pending);
        assert_eq!(pool.counts(), pool.audit_counts());
        let (rx, tx) = pool.reserve_pair().unwrap();
        assert!(rx < 3 && tx >= 3);
        assert_eq!(pool.counts(), pool.audit_counts());
        assert_eq!(pool.counts().rx_borrowed, 1);
        assert_eq!(pool.counts().tx_reserved, 1);
    }

    #[test]
    fn descriptors_cannot_cross_pools_or_be_completed_twice() {
        let mut pool = pool();
        let tx_addr = POOL_SIZE * 4096 + 256;
        assert!(
            pool.claim(tx_addr, 60, 0, State::RxKernel, State::RxReady)
                .is_err()
        );
        pool.states[POOL_SIZE] = State::TxKernel;
        pool.claim(tx_addr, 0, 0, State::TxKernel, State::TxFree)
            .unwrap();
        assert!(
            pool.claim(tx_addr, 0, 0, State::TxKernel, State::TxFree)
                .is_err()
        );
        assert!(
            pool.claim(256, 0, 0, State::TxKernel, State::TxFree)
                .is_err()
        );
    }

    #[test]
    fn invalid_rx_descriptors_do_not_transfer_ownership() {
        let mut pool = pool();
        pool.states[0] = State::RxKernel;
        for (addr, length, options) in [
            (POOL_SIZE * 2 * 4096, 60, 0),
            (4090, 60, 0),
            (256, MAX_PACKET_SIZE + 1, 0),
            (256, 60, 1),
        ] {
            assert!(
                pool.claim(addr, length, options, State::RxKernel, State::RxReady)
                    .is_err()
            );
            assert_eq!(pool.states[0], State::RxKernel);
        }
    }

    #[test]
    fn abandoned_rx_lease_is_recycled_even_on_unwind() {
        let mut pool = pool();
        pool.rx_refill.pop();
        pool.states[POOL_SIZE - 1] = State::RxBorrowed;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _lease = RxLease {
                index: POOL_SIZE - 1,
                state: &mut pool.states[POOL_SIZE - 1],
                refill: &mut pool.rx_refill,
            };
            panic!("simulated packet processing failure");
        }));
        assert!(result.is_err());
        assert_eq!(pool.counts().rx_refill, POOL_SIZE);
        assert_eq!(pool.rx_refill.len(), POOL_SIZE);
    }

    #[test]
    fn tx_reservation_unwind_does_not_queue_or_lose_the_frame() {
        let mut pool = pool();
        let index = pool.tx_free.pop().unwrap();
        pool.states[index] = State::TxReserved;
        let mut queued = 0;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _lease = TxLease {
                index,
                state: &mut pool.states[index],
                free: &mut pool.tx_free,
                pending: &mut pool.tx_pending,
                queued: &mut queued,
                committed: false,
            };
            panic!("simulated packet construction failure");
        }));
        assert!(result.is_err());
        assert_eq!(pool.counts().tx_free, POOL_SIZE);
        assert_eq!(pool.tx_free.len(), POOL_SIZE);
        assert!(pool.tx_pending.is_empty());
        assert_eq!(queued, 0);
    }

    #[test]
    fn committed_tx_reservation_is_not_returned_to_the_free_pool() {
        let mut pool = pool();
        let index = pool.tx_free.pop().unwrap();
        pool.states[index] = State::TxReserved;
        let mut queued = 0;
        {
            let mut lease = TxLease {
                index,
                state: &mut pool.states[index],
                free: &mut pool.tx_free,
                pending: &mut pool.tx_pending,
                queued: &mut queued,
                committed: false,
            };
            lease.commit();
        }
        assert_eq!(pool.counts().tx_free, POOL_SIZE - 1);
        assert_eq!(pool.tx_pending.pop_front(), Some(index));
        assert_eq!(pool.states[index], State::TxPending);
        assert_eq!(queued, 1);
    }

    #[test]
    fn paired_receive_preserves_rx_until_a_reply_buffer_is_available() {
        let mut pool = pool();
        pool.rx_refill.retain(|index| *index != 0);
        pool.states[0] = State::RxReady;
        pool.rx_ready.push_back(0);
        let free = std::mem::take(&mut pool.tx_free);
        pool.states[POOL_SIZE..].fill(State::TxKernel);
        assert_eq!(pool.reserve_pair(), None);
        assert_eq!(pool.rx_ready.front(), Some(&0));
        assert_eq!(pool.states[0], State::RxReady);
        pool.tx_free.push(free[0]);
        pool.states[free[0]] = State::TxFree;
        assert_eq!(pool.reserve_pair(), Some((0, free[0])));
        assert_eq!(pool.states[0], State::RxBorrowed);
        assert_eq!(pool.states[free[0]], State::TxReserved);
    }
}
