//! Cooperative, thread-local networking. No executor or blocking polling is used.

use std::{
    cell::RefCell,
    future::poll_fn,
    io,
    rc::Rc,
    task::Poll,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use smoltcp::{
    iface::{Interface, PollIngressSingleResult, SocketHandle, SocketSet},
    socket::tcp::{self, State},
    time::Instant as StackInstant,
};

use crate::{Counters, FrameCounts, POOL_SIZE, RING_SIZE, XdpDevice, arp::ArpStats};

pub(crate) const MAX_SOCKETS: usize = 128;
const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) struct Orphan {
    handle: SocketHandle,
    deadline: Instant,
}

pub(crate) struct Shared {
    pub(crate) interface: Interface,
    pub(crate) sockets: SocketSet<'static>,
    pub(crate) started: Instant,
    pub(crate) next_port: u16,
    pub(crate) active_open_supported: bool,
    orphans: Vec<Orphan>,
    failure: Option<String>,
    shutdown: bool,
    stopped: bool,
    statistics: ReactorStats,
}

impl Shared {
    pub(crate) fn new(interface: Interface) -> Self {
        Self {
            interface,
            sockets: SocketSet::new(vec![]),
            started: Instant::now(),
            next_port: 49152,
            active_open_supported: true,
            orphans: Vec::new(),
            failure: None,
            shutdown: false,
            stopped: false,
            statistics: ReactorStats::default(),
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
            self.sockets.remove(handle);
            return;
        }
        let socket = self.sockets.get_mut::<tcp::Socket>(handle);
        if abort {
            socket.abort();
        } else {
            socket.close();
        }
        self.orphans.push(Orphan {
            handle,
            deadline: Instant::now() + CLOSE_TIMEOUT,
        });
    }

    pub(crate) fn fail(&mut self, message: String) {
        if self.failure.is_none() {
            self.failure = Some(message);
            for (_, socket) in self.sockets.iter_mut() {
                let smoltcp::socket::Socket::Tcp(socket) = socket;
                socket.abort();
            }
        }
    }

    fn reap(&mut self) -> Result<()> {
        let mut expired = false;
        self.orphans.retain(|orphan| {
            let socket = self.sockets.get_mut::<tcp::Socket>(orphan.handle);
            if socket.state() == State::TimeWait
                || (socket.state() == State::Closed && socket.remote_endpoint().is_none())
            {
                self.sockets.remove(orphan.handle);
                false
            } else if Instant::now() >= orphan.deadline {
                expired = true;
                true
            } else {
                true
            }
        });
        ensure!(
            !expired,
            "TCP orphan did not finish closing within two seconds"
        );
        Ok(())
    }
}

/// A snapshot updated after each completed reactor round.
#[derive(Clone, Copy, Debug, Default)]
pub struct ReactorStats {
    pub rounds: u64,
    pub frames: FrameCounts,
    pub counters: Counters,
    pub arp: ArpStats,
}

/// A thread-local handle used to create TCP sockets and request reactor shutdown.
///
/// The handle and sockets are deliberately not `Send`/`Sync`. On Tokio, use a
/// current-thread runtime with `LocalSet` and `spawn_local`.
#[derive(Clone)]
pub struct ReactorHandle {
    pub(crate) shared: Rc<RefCell<Shared>>,
}

impl ReactorHandle {
    pub fn statistics(&self) -> ReactorStats {
        self.shared.borrow().statistics
    }

    /// Number of live and closing sockets, including the listener backlog.
    pub fn socket_count(&self) -> usize {
        self.shared.borrow().sockets.iter().count()
    }

    /// Stop the reactor and wake pending socket operations with `BrokenPipe`.
    ///
    /// For graceful shutdown, first close/drop the sockets and wait for
    /// [`Self::socket_count`] to reach zero. This method aborts any sockets left.
    pub fn shutdown(&self) {
        let mut shared = self.shared.borrow_mut();
        shared.shutdown = true;
        shared.fail("reactor shutdown requested".into());
    }
}

/// Drives one AF_XDP queue and its smoltcp interface in bounded cooperative rounds.
pub struct Reactor {
    device: Option<XdpDevice>,
    handle: ReactorHandle,
}

impl Reactor {
    /// Take ownership of an interface configured for `device`.
    ///
    /// The interface's timestamp origin should be zero. The reactor uses elapsed
    /// monotonic time from construction and advances timers even without ingress.
    pub fn new(device: XdpDevice, interface: Interface) -> Self {
        let mut shared = Shared::new(interface);
        shared.active_open_supported = !device.shares_arp();
        shared.statistics.frames = device.packet_socket().frame_counts();
        Self {
            device: Some(device),
            handle: ReactorHandle {
                shared: Rc::new(RefCell::new(shared)),
            },
        }
    }

    pub fn handle(&self) -> ReactorHandle {
        self.handle.clone()
    }

    fn tick(&mut self) -> Result<()> {
        let device = self
            .device
            .as_mut()
            .expect("reactor owns its device while running");
        device.progress()?;
        let mut shared = self.handle.shared.borrow_mut();
        let timestamp = StackInstant::from_micros(
            i64::try_from(shared.started.elapsed().as_micros())
                .context("reactor clock overflow")?,
        );
        let Shared {
            interface, sockets, ..
        } = &mut *shared;
        interface.poll_maintenance(timestamp);
        for _ in 0..RING_SIZE {
            if interface.poll_ingress_single(timestamp, device, sockets)
                == PollIngressSingleResult::None
            {
                break;
            }
        }
        interface.poll_egress(timestamp, device, sockets);
        device.progress()?;
        shared.reap()?;
        shared.statistics = ReactorStats {
            rounds: shared.statistics.rounds + 1,
            frames: device.packet_socket().frame_counts(),
            counters: device.packet_socket().counters(),
            arp: device.arp_stats(),
        };
        Ok(())
    }

    /// Run until shutdown, returning the device for final ownership/statistics checks.
    ///
    /// This continuously polls and cooperatively yields; idle CPU use is intentional.
    /// Device and close-timeout failures stop the reactor and wake all pending I/O.
    /// Dropping/cancelling this future also wakes sockets, but cannot flush packets.
    pub async fn run(mut self) -> Result<XdpDevice> {
        let mut draining = None;
        loop {
            if let Err(error) = self.tick() {
                self.handle
                    .shared
                    .borrow_mut()
                    .fail(format!("reactor failed: {error:#}"));
                return Err(error);
            }
            if self.handle.shared.borrow().shutdown {
                let deadline = draining.get_or_insert_with(|| Instant::now() + CLOSE_TIMEOUT);
                let counts = self
                    .device
                    .as_ref()
                    .expect("device is present")
                    .packet_socket()
                    .frame_counts();
                if counts.tx_free == POOL_SIZE {
                    return Ok(self.device.take().expect("device is present"));
                }
                ensure!(
                    Instant::now() < *deadline,
                    "reactor TX drain timed out: {counts:?}"
                );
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
            shared.sockets.remove(orphan.handle);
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
        assert!(
            shared.reap().is_err(),
            "unsent resets must not be silently discarded"
        );
    }
}
