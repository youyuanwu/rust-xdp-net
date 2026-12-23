//! Cooperative, thread-local networking with optional Tokio readiness waits.

#[cfg(feature = "tokio")]
mod polling;
#[cfg(feature = "tokio")]
pub use polling::PollMode;

use std::{
    cell::RefCell,
    collections::HashMap,
    future::poll_fn,
    io,
    rc::Rc,
    task::{Poll, Waker},
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use smoltcp::{
    iface::{Interface, PollIngressSingleResult, SocketHandle, SocketSet},
    socket::{
        Socket,
        tcp::{self, State},
    },
    time::Instant as StackInstant,
};

use crate::ports::{PortLease, REUSE_DELAY};
use crate::tcp::{PortRegistry, RssConfig};
use crate::{Counters, FrameCounts, POOL_SIZE, RING_SIZE, XdpDevice, arp::ArpStats};

pub(crate) const MAX_SOCKETS: usize = 128;
const DEFAULT_CLOSE_TIMEOUT: Duration = Duration::from_secs(10);
const RESET_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) struct Orphan {
    handle: SocketHandle,
    deadline: Instant,
    resetting: bool,
}

pub(crate) struct Shared {
    pub(crate) interface: Interface,
    pub(crate) sockets: SocketSet<'static>,
    pub(crate) started: Instant,
    pub(crate) ports: PortRegistry,
    pub(crate) udp_ports: crate::udp::PortRegistry,
    pub(crate) queue_id: u32,
    pub(crate) port_leases: HashMap<SocketHandle, Rc<PortLease>>,
    pub(crate) udp_port_leases: HashMap<SocketHandle, Rc<PortLease<crate::protocol::Udp>>>,
    pub(crate) udp_send_waiters: HashMap<SocketHandle, (usize, Waker)>,
    pub(crate) active_open_supported: bool,
    pub(crate) udp_supported: bool,
    pub(crate) rss: Option<RssConfig>,
    pub(crate) udp_rss: Option<crate::udp::RssConfig>,
    #[cfg(feature = "test-util")]
    arp_copies_paused: Option<bool>,
    #[cfg(feature = "test-util")]
    arp_endpoint_disconnect: Option<bool>,
    orphans: Vec<Orphan>,
    failure: Option<String>,
    #[cfg(feature = "tokio")]
    failure_signal: tokio::sync::watch::Sender<Option<String>>,
    #[cfg(feature = "tokio")]
    wake: Option<std::sync::Arc<tokio::sync::Notify>>,
    shutdown: bool,
    stopped: bool,
    statistics: ReactorStats,
}

impl Shared {
    #[cfg(test)]
    pub(crate) fn new(interface: Interface) -> Self {
        Self::with_ports(interface, 0, PortRegistry::default())
    }

    #[cfg(test)]
    pub(crate) fn with_ports(interface: Interface, queue_id: u32, ports: PortRegistry) -> Self {
        Self::with_port_registries(
            interface,
            queue_id,
            ports,
            crate::udp::PortRegistry::default(),
        )
    }

    pub(crate) fn with_port_registries(
        interface: Interface,
        queue_id: u32,
        ports: PortRegistry,
        udp_ports: crate::udp::PortRegistry,
    ) -> Self {
        Self {
            interface,
            sockets: SocketSet::new(vec![]),
            started: Instant::now(),
            ports,
            udp_ports,
            queue_id,
            port_leases: HashMap::new(),
            udp_port_leases: HashMap::new(),
            udp_send_waiters: HashMap::new(),
            active_open_supported: true,
            udp_supported: true,
            rss: None,
            udp_rss: None,
            #[cfg(feature = "test-util")]
            arp_copies_paused: None,
            #[cfg(feature = "test-util")]
            arp_endpoint_disconnect: None,
            orphans: Vec::new(),
            failure: None,
            #[cfg(feature = "tokio")]
            failure_signal: tokio::sync::watch::channel(None).0,
            #[cfg(feature = "tokio")]
            wake: None,
            shutdown: false,
            stopped: false,
            statistics: ReactorStats::default(),
        }
    }

    pub(crate) fn notify(&self) {
        #[cfg(feature = "tokio")]
        if let Some(wake) = &self.wake {
            wake.notify_one();
        }
    }

    pub(crate) fn check(&self) -> io::Result<()> {
        if let Some(message) = &self.failure {
            return Err(io::Error::new(io::ErrorKind::BrokenPipe, message.clone()));
        }
        if self.shutdown {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "reactor is shutting down",
            ));
        }
        Ok(())
    }

    pub(crate) fn capacity(&self, additional: usize) -> io::Result<()> {
        if additional > MAX_SOCKETS - self.sockets.iter().count() {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "reactor socket limit reached",
            ));
        }
        Ok(())
    }

    pub(crate) fn retire(&mut self, handle: SocketHandle, abort: bool) {
        if self.stopped {
            self.remove_socket(handle);
            return;
        }
        self.hold_time_wait_port(handle);
        let socket = self.sockets.get_mut::<tcp::Socket>(handle);
        if abort {
            socket.abort();
        } else {
            socket.close();
        }
        let resetting = socket.state() == State::Closed;
        let timeout = if resetting {
            RESET_TIMEOUT
        } else {
            socket
                .timeout()
                .map(|timeout| Duration::from_micros(timeout.total_micros()))
                .unwrap_or(DEFAULT_CLOSE_TIMEOUT)
        };
        self.orphans.push(Orphan {
            handle,
            deadline: Instant::now() + timeout,
            resetting,
        });
        self.notify();
    }

    pub(crate) fn fail(&mut self, message: String) {
        if self.failure.is_none() {
            #[cfg(feature = "tokio")]
            self.failure_signal.send_replace(Some(message.clone()));
            self.failure = Some(message);
            for (handle, socket) in self.sockets.iter_mut() {
                match socket {
                    Socket::Tcp(socket) => {
                        if !matches!(socket.state(), State::Listen | State::Closed)
                            && let Some(lease) = self.port_leases.get(&handle)
                        {
                            lease.hold_until(Instant::now() + REUSE_DELAY);
                        }
                        socket.abort();
                    }
                    Socket::Udp(socket) => socket.close(),
                }
            }
            self.udp_send_waiters.clear();
        }
    }

    pub(crate) fn add_socket(
        &mut self,
        socket: tcp::Socket<'static>,
        lease: Rc<PortLease>,
    ) -> SocketHandle {
        let handle = self.sockets.add(socket);
        self.port_leases.insert(handle, lease);
        handle
    }

    pub(crate) fn add_udp_socket(
        &mut self,
        socket: smoltcp::socket::udp::Socket<'static>,
        lease: Rc<PortLease<crate::protocol::Udp>>,
    ) -> SocketHandle {
        let handle = self.sockets.add(socket);
        self.udp_port_leases.insert(handle, lease);
        handle
    }

    fn hold_time_wait_port(&self, handle: SocketHandle) {
        if let Socket::Tcp(socket) = self.sockets.get(handle)
            && socket.state() == State::TimeWait
            && let Some(lease) = self.port_leases.get(&handle)
        {
            lease.hold_until(Instant::now() + REUSE_DELAY);
        }
    }

    pub(crate) fn remove_socket(&mut self, handle: SocketHandle) {
        self.hold_time_wait_port(handle);
        self.sockets.remove(handle);
        self.port_leases.remove(&handle);
        self.udp_port_leases.remove(&handle);
        self.udp_send_waiters.remove(&handle);
    }

    pub(crate) fn wake_udp_send_waiters(&mut self) {
        // smoltcp can reclaim TX padding without invoking its UDP send waker.
        let sockets = &self.sockets;
        self.udp_send_waiters.retain(|handle, (queued, waker)| {
            if sockets
                .get::<smoltcp::socket::udp::Socket>(*handle)
                .send_queue()
                < *queued
            {
                waker.wake_by_ref();
                false
            } else {
                true
            }
        });
    }

    pub(crate) fn reap(&mut self) -> Result<()> {
        self.reap_at(Instant::now())
    }

    pub(crate) fn reap_at(&mut self, now: Instant) -> Result<()> {
        let mut expired = None;
        for index in (0..self.orphans.len()).rev() {
            let orphan = &mut self.orphans[index];
            let socket = self.sockets.get_mut::<tcp::Socket>(orphan.handle);
            if socket.state() == State::TimeWait
                || (socket.state() == State::Closed && socket.remote_endpoint().is_none())
            {
                // Egress can time out TCP and submit its reset before reaping sees CLOSED.
                if socket.state() == State::Closed
                    && !orphan.resetting
                    && let Some(lease) = self.port_leases.get(&orphan.handle)
                {
                    lease.hold_until(now + REUSE_DELAY);
                }
                let handle = self.orphans.swap_remove(index).handle;
                self.remove_socket(handle);
            } else if !orphan.resetting
                && (socket.state() == State::Closed || now >= orphan.deadline)
            {
                eprintln!(
                    "queue {}: TCP close did not complete gracefully; resetting {:?} -> {:?} (state={}, send_queue={}, recv_queue={})",
                    self.queue_id,
                    socket.local_endpoint(),
                    socket.remote_endpoint(),
                    socket.state(),
                    socket.send_queue(),
                    socket.recv_queue(),
                );
                socket.abort();
                orphan.resetting = true;
                orphan.deadline = now + RESET_TIMEOUT;
                if let Some(lease) = self.port_leases.get(&orphan.handle) {
                    lease.hold_until(orphan.deadline + REUSE_DELAY);
                }
            } else if now >= orphan.deadline {
                expired = Some(format!(
                    "queue={}, handle={:?}, state={}, local={:?}, remote={:?}, send_queue={}, recv_queue={}",
                    self.queue_id,
                    orphan.handle,
                    socket.state(),
                    socket.local_endpoint(),
                    socket.remote_endpoint(),
                    socket.send_queue(),
                    socket.recv_queue(),
                ));
            }
        }
        if let Some(details) = expired {
            anyhow::bail!("TCP reset was not submitted within two seconds: {details}");
        }
        Ok(())
    }
}

/// A snapshot updated after each completed round and during failure cleanup.
#[derive(Clone, Copy, Debug, Default)]
pub struct ReactorStats {
    pub rounds: u64,
    /// AF_XDP readiness wakes that brought packets into the local RX queue.
    pub rx_wakes: u64,
    /// Coalesced notifications from application operations or ARP sharing.
    pub software_wakes: u64,
    /// Stack, cleanup, or safety timer expirations while waiting.
    pub timer_wakes: u64,
    pub frames: FrameCounts,
    pub counters: Counters,
    pub arp: ArpStats,
}

/// A thread-local handle used to create TCP/UDP sockets and request shutdown.
///
/// The handle and sockets are deliberately not `Send`/`Sync`. On Tokio, use a
/// current-thread runtime with `LocalSet` and `spawn_local`.
#[derive(Clone)]
pub struct ReactorHandle {
    pub(crate) shared: Rc<RefCell<Shared>>,
}

impl ReactorHandle {
    #[cfg(feature = "tokio")]
    pub(crate) async fn failed(&self) -> io::Error {
        let mut receiver = self.shared.borrow().failure_signal.subscribe();
        let message = receiver
            .wait_for(|message| message.is_some())
            .await
            .expect("reactor handle retains a failure sender")
            .as_ref()
            .expect("failure is set")
            .clone();
        io::Error::new(io::ErrorKind::BrokenPipe, message)
    }

    pub fn statistics(&self) -> ReactorStats {
        self.shared.borrow().statistics
    }

    #[cfg(feature = "tokio")]
    pub(crate) fn record_device_statistics(&self, device: &XdpDevice) {
        let mut shared = self.shared.borrow_mut();
        shared.statistics = ReactorStats {
            frames: device.packet_socket().frame_counts(),
            counters: device.packet_socket().counters(),
            arp: device.arp_stats(),
            ..shared.statistics
        };
    }

    /// Number of live and closing sockets, including the listener backlog.
    pub fn socket_count(&self) -> usize {
        self.shared.borrow().sockets.iter().count()
    }

    /// Advance this reactor's stack clock for controlled-time integration tests.
    ///
    /// Available only with `test-util`. The next reactor round sees the advance,
    /// including TCP timers; this does not flush or replace neighbor entries.
    /// Wall-clock cleanup deadlines and TCP port reuse holds remain unchanged.
    #[cfg(feature = "test-util")]
    pub fn advance_stack_time(&self, duration: Duration) -> io::Result<()> {
        let mut shared = self.shared.borrow_mut();
        shared.check()?;
        let started = shared.started.checked_sub(duration).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "stack clock advance overflow")
        })?;
        i64::try_from(started.elapsed().as_micros()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "stack clock advance overflow")
        })?;
        shared.started = started;
        shared.notify();
        Ok(())
    }

    /// Pause copied ARP ingress for controlled saturation tests with `test-util`.
    ///
    /// Only nonzero ARP-sharing queues support this control. It takes effect on
    /// the next reactor round; network ingress, TCP, and timers keep running.
    #[cfg(feature = "test-util")]
    pub fn set_arp_copies_paused(&self, paused: bool) -> io::Result<()> {
        let mut shared = self.shared.borrow_mut();
        shared.check()?;
        let control = shared.arp_copies_paused.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "ARP copy pause requires a nonzero ARP-sharing queue",
            )
        })?;
        *control = paused;
        shared.notify();
        Ok(())
    }

    /// Drop this queue's actual ARP ring endpoint on the next round with `test-util`.
    ///
    /// The device and application stay alive so the peer detects disconnection
    /// through normal ARP ingress, rather than a synthetic worker error.
    #[cfg(feature = "test-util")]
    pub fn disconnect_arp_endpoint(&self) -> io::Result<()> {
        let mut shared = self.shared.borrow_mut();
        shared.check()?;
        let requested = shared.arp_endpoint_disconnect.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "ARP endpoint disconnection requires an ARP-sharing queue",
            )
        })?;
        if *requested {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "ARP endpoint disconnection already requested",
            ));
        }
        *requested = true;
        shared.notify();
        Ok(())
    }

    /// Stop the reactor and wake pending socket operations with `BrokenPipe`.
    ///
    /// For graceful shutdown, first close/drop the sockets and wait for
    /// [`Self::socket_count`] to reach zero. This method aborts any sockets left.
    /// TX draining has no deadline; drop the reactor future to cancel the wait.
    pub fn shutdown(&self) {
        let mut shared = self.shared.borrow_mut();
        shared.shutdown = true;
        shared.fail("reactor shutdown requested".into());
        shared.notify();
    }
}

/// Drives one AF_XDP queue and its smoltcp interface in bounded cooperative rounds.
pub struct Reactor {
    #[cfg(feature = "tokio")]
    wait: Option<polling::IdleWait>,
    device: Option<XdpDevice>,
    handle: ReactorHandle,
}

impl Reactor {
    /// Take ownership of an interface configured for `device`.
    ///
    /// The interface's timestamp origin should be zero. The reactor uses elapsed
    /// monotonic time from construction and advances timers even without ingress.
    pub fn new(device: XdpDevice, interface: Interface) -> Self {
        Self::new_with_ports(device, interface, PortRegistry::default())
    }

    /// Construct a reactor sharing TCP port reservations with other queue workers.
    ///
    /// Use one registry for one interface/local IPv4 address, with distinct queue
    /// IDs. The registry does not configure steering or enable multi-queue connects.
    /// The optional Tokio application runner supplies a shared registry automatically.
    pub fn new_with_ports(device: XdpDevice, interface: Interface, ports: PortRegistry) -> Self {
        Self::new_with_port_registries(
            device,
            interface,
            ports,
            crate::udp::PortRegistry::default(),
        )
    }

    /// Construct a reactor sharing independent TCP and UDP port registries.
    ///
    /// Use the same pair across workers on one interface/local IPv4 address.
    /// UDP leases have no TCP TIME_WAIT hold. The application runner supplies
    /// both registries automatically; receive placement still requires RSS.
    pub fn new_with_port_registries(
        device: XdpDevice,
        interface: Interface,
        ports: PortRegistry,
        udp_ports: crate::udp::PortRegistry,
    ) -> Self {
        let mut shared =
            Shared::with_port_registries(interface, device.queue_id(), ports, udp_ports);
        shared.active_open_supported = !device.shares_arp();
        shared.udp_supported = !device.shares_arp();
        #[cfg(feature = "test-util")]
        {
            shared.arp_copies_paused =
                (device.shares_arp() && device.queue_id() != 0).then_some(false);
            shared.arp_endpoint_disconnect = device.shares_arp().then_some(false);
        }
        shared.statistics.frames = device.packet_socket().frame_counts();
        Self {
            #[cfg(feature = "tokio")]
            wait: None,
            device: Some(device),
            handle: ReactorHandle {
                shared: Rc::new(RefCell::new(shared)),
            },
        }
    }

    pub fn handle(&self) -> ReactorHandle {
        self.handle.clone()
    }

    /// Opt in to TCP RSS-aware client ports using verified reply-placement parameters.
    ///
    /// Queried settings are re-read in their original namespace before each
    /// connect; that namespace and interface index must match this device.
    /// The deployment must keep RSS and overriding flow rules stable throughout
    /// connection lifetimes. This method does not install or modify NIC settings.
    /// Configure once, before creating sockets through the reactor handle.
    pub fn with_rss(self, rss: RssConfig) -> io::Result<Self> {
        let device = self.device.as_ref().expect("reactor owns its device");
        rss.validate_worker(device.interface_identity(), device.queue_id())?;
        let mut shared = self.handle.shared.borrow_mut();
        if shared.rss.is_some() || shared.sockets.iter().next().is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "configure TCP RSS once, before creating sockets",
            ));
        }
        shared.rss = Some(rss);
        drop(shared);
        Ok(self)
    }

    /// Opt in to fixed-peer UDP clients with independently verified UDP RSS.
    ///
    /// TCP RSS is a distinct policy type and does not enable UDP clients.
    /// Configure once before creating sockets. The interface/namespace and
    /// protocol-specific hash fields are rechecked before every new client.
    /// No NIC settings are changed, and arbitrary `send_to` remains guarded.
    pub fn with_udp_rss(self, rss: crate::udp::RssConfig) -> io::Result<Self> {
        let device = self.device.as_ref().expect("reactor owns its device");
        rss.validate_worker(device.interface_identity(), device.queue_id())?;
        let mut shared = self.handle.shared.borrow_mut();
        if shared.udp_rss.is_some() || shared.sockets.iter().next().is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "configure UDP RSS once, before creating sockets",
            ));
        }
        shared.udp_rss = Some(rss);
        drop(shared);
        Ok(self)
    }

    fn tick(&mut self) -> Result<bool> {
        let device = self
            .device
            .as_mut()
            .expect("reactor owns its device while running");
        device.progress()?;
        let mut shared = self.handle.shared.borrow_mut();
        #[cfg(feature = "test-util")]
        {
            device.set_arp_copies_paused(shared.arp_copies_paused.unwrap_or(false));
            if shared.arp_endpoint_disconnect == Some(true) {
                device.disconnect_arp_endpoint();
            }
        }
        let timestamp = StackInstant::from_micros(
            i64::try_from(shared.started.elapsed().as_micros())
                .context("reactor clock overflow")?,
        );
        let Shared {
            interface, sockets, ..
        } = &mut *shared;
        interface.poll_maintenance(timestamp);
        let mut ingress = false;
        for _ in 0..RING_SIZE {
            if interface.poll_ingress_single(timestamp, device, sockets)
                == PollIngressSingleResult::None
            {
                break;
            }
            ingress = true;
        }
        interface.poll_egress(timestamp, device, sockets);
        shared.wake_udp_send_waiters();
        device.progress()?;
        shared.reap()?;
        let counters = device.packet_socket().counters();
        let frames = device.packet_socket().frame_counts();
        // EPOLLOUT indicates space, not completion. Keep reclaiming TX,
        // including when RX is blocked on a paired TX token.
        let active = ingress
            || frames.rx_ready != 0
            || frames.tx_free != POOL_SIZE
            || counters.tx_queued != shared.statistics.counters.tx_queued
            || counters.tx_completed != shared.statistics.counters.tx_completed;
        shared.statistics = ReactorStats {
            rounds: shared.statistics.rounds + 1,
            frames,
            counters,
            arp: device.arp_stats(),
            ..shared.statistics
        };
        Ok(active)
    }

    /// Run until shutdown, returning the device for final ownership/statistics checks.
    ///
    /// This continuously polls and cooperatively yields; idle CPU use is intentional.
    /// Device and reset-submission failures stop the reactor and wake pending I/O.
    /// Shutdown waits for TX reclamation without a deadline. Drop this future
    /// directly or abort its spawned task to cancel; dropping a JoinHandle only detaches.
    /// Dropping/cancelling this future also wakes sockets, but cannot flush packets.
    pub async fn run(mut self) -> Result<XdpDevice> {
        self.drive(true).await?;
        Ok(self.device.take().expect("device is present"))
    }

    #[cfg(feature = "tokio")]
    pub(crate) async fn run_retaining_device(mut self) -> (XdpDevice, Result<()>) {
        // The runner cancels local tasks before draining this retained device.
        let result = self.drive(false).await;
        self.handle
            .record_device_statistics(self.device.as_ref().expect("device is present"));
        (self.device.take().expect("device is present"), result)
    }

    async fn drive(&mut self, drain_tx: bool) -> Result<()> {
        let result = self.drive_inner(drain_tx).await;
        if let Err(error) = &result {
            self.handle
                .shared
                .borrow_mut()
                .fail(format!("reactor failed: {error:#}"));
        }
        result
    }

    async fn drive_inner(&mut self, drain_tx: bool) -> Result<()> {
        loop {
            let _active = self.tick()?;
            if self.handle.shared.borrow().shutdown {
                let counts = self
                    .device
                    .as_ref()
                    .expect("device is present")
                    .packet_socket()
                    .frame_counts();
                if !drain_tx || counts.tx_free == POOL_SIZE {
                    return Ok(());
                }
            }
            #[cfg(feature = "tokio")]
            if let Some(wait) = &mut self.wait {
                wait.after_tick(
                    _active,
                    &self.handle.shared,
                    self.device.as_mut().expect("device is present"),
                )
                .await?;
            }
            yield_now().await;
        }
    }
}

impl Drop for Reactor {
    fn drop(&mut self) {
        let mut shared = self.handle.shared.borrow_mut();
        shared.fail("reactor stopped".into());
        shared.stopped = true;
        let orphans = std::mem::take(&mut shared.orphans);
        for orphan in orphans {
            shared.remove_socket(orphan.handle);
        }
    }
}

pub(crate) async fn yield_now() {
    let mut yielded = false;
    poll_fn(|cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use smoltcp::{
        iface::Config,
        phy::{Loopback, Medium},
        wire::{EthernetAddress, IpCidr, Ipv4Address},
    };

    #[test]
    fn aborted_socket_is_not_reaped_before_its_reset_can_be_submitted() {
        let mut device = Loopback::new(Medium::Ethernet);
        let config = Config::new(EthernetAddress([2, 0, 0, 0, 0, 1]).into());
        let mut interface = Interface::new(config, &mut device, StackInstant::from_millis(0));
        interface.update_ip_addrs(|addresses| {
            addresses
                .push(IpCidr::new(Ipv4Address::new(192, 0, 2, 2).into(), 24))
                .unwrap();
        });
        let mut shared = Shared::new(interface);
        let mut socket = tcp::Socket::new(
            tcp::SocketBuffer::new(vec![0; 64]),
            tcp::SocketBuffer::new(vec![0; 64]),
        );
        socket
            .connect(
                shared.interface.context(),
                (Ipv4Address::new(192, 0, 2, 1), 8000),
                49152,
            )
            .unwrap();
        let handle = shared.sockets.add(socket);
        shared.retire(handle, true);
        shared.reap().unwrap();
        assert_eq!(shared.sockets.iter().count(), 1);
        shared.orphans[0].deadline = Instant::now() - Duration::from_secs(1);
        assert!(shared.reap().is_err());
        let socket = shared.sockets.get::<tcp::Socket>(handle);
        assert_eq!(socket.state(), State::Closed);
        assert!(socket.remote_endpoint().is_some());
        assert_eq!(shared.sockets.iter().count(), 1);
    }

    #[cfg(feature = "test-util")]
    #[test]
    fn arp_disconnect_rejects_missing_endpoints_duplicate_requests_and_failure() {
        let mut device = Loopback::new(Medium::Ethernet);
        let interface = Interface::new(
            Config::new(EthernetAddress([2, 0, 0, 0, 0, 1]).into()),
            &mut device,
            StackInstant::ZERO,
        );
        let handle = ReactorHandle {
            shared: Rc::new(RefCell::new(Shared::new(interface))),
        };
        assert_eq!(
            handle.disconnect_arp_endpoint().unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        handle.shared.borrow_mut().arp_endpoint_disconnect = Some(false);
        handle.disconnect_arp_endpoint().unwrap();
        assert_eq!(
            handle.disconnect_arp_endpoint().unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        handle.shutdown();
        assert_eq!(
            handle.disconnect_arp_endpoint().unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
    }

    #[cfg(feature = "test-util")]
    #[test]
    fn stack_clock_advance_rejects_overflow_and_stopped_reactors_without_mutation() {
        let mut device = Loopback::new(Medium::Ethernet);
        let interface = Interface::new(
            Config::new(EthernetAddress([2, 0, 0, 0, 0, 1]).into()),
            &mut device,
            StackInstant::ZERO,
        );
        let handle = ReactorHandle {
            shared: Rc::new(RefCell::new(Shared::new(interface))),
        };
        let started = handle.shared.borrow().started;
        assert_eq!(
            handle.advance_stack_time(Duration::MAX).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(handle.shared.borrow().started, started);
        handle.advance_stack_time(Duration::from_secs(61)).unwrap();
        assert!(handle.shared.borrow().started.elapsed() >= Duration::from_secs(61));
        let advanced = handle.shared.borrow().started;
        handle.shutdown();
        assert_eq!(
            handle
                .advance_stack_time(Duration::from_secs(1))
                .unwrap_err()
                .kind(),
            io::ErrorKind::BrokenPipe
        );
        assert_eq!(handle.shared.borrow().started, advanced);
    }
}
