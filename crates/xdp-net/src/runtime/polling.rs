use super::{Reactor, Shared};
use crate::XdpDevice;
use anyhow::{Context, Result, ensure};
use smoltcp::time::Instant as StackInstant;
use std::{
    cell::RefCell,
    num::NonZeroU32,
    os::fd::OwnedFd,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{Interest, unix::AsyncFd},
    sync::Notify,
};

const MAX_IDLE_WAIT: Duration = Duration::from_millis(10);

/// Scheduling policy for each `XdpApp` worker. Waiting uses AF_XDP socket
/// readiness, not direct NIC interrupt control. Both waiting modes schedule
/// a safety recheck after 10 ms at most, not a guarantee of wakeup latency.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PollMode {
    /// Continuously poll, yielding to other local tasks after every round.
    #[default]
    Busy,
    /// Wait after the first idle round.
    Interrupt,
    /// Wait after this many consecutive idle rounds, not packets or microseconds.
    Adaptive { idle_poll_threshold: NonZeroU32 },
}

impl PollMode {
    pub(crate) fn idle_threshold(self) -> Option<NonZeroU32> {
        match self {
            Self::Busy => None,
            Self::Interrupt => Some(NonZeroU32::MIN),
            Self::Adaptive {
                idle_poll_threshold,
            } => Some(idle_poll_threshold),
        }
    }
}

impl Reactor {
    pub(crate) fn enable_wait(&mut self, threshold: NonZeroU32, wake: Arc<Notify>) -> Result<()> {
        let device = self.device.as_ref().expect("reactor owns its device");
        let fd = device.packet_socket().readiness_fd()?;
        // SAFETY: AsyncFd takes exclusive ownership of a stable OwnedFd.
        let rx = unsafe { AsyncFd::register_with_interest(fd, Interest::READABLE) }
            .context("register AF_XDP RX readiness")?;
        self.handle.shared.borrow_mut().wake = Some(wake.clone());
        self.wait = Some(IdleWait {
            threshold,
            idle_rounds: 0,
            rx,
            wake,
        });
        Ok(())
    }
}

pub(super) struct IdleWait {
    threshold: NonZeroU32,
    idle_rounds: u32,
    rx: AsyncFd<OwnedFd>,
    wake: Arc<Notify>,
}

impl IdleWait {
    pub(super) async fn after_tick(
        &mut self,
        active: bool,
        shared: &RefCell<Shared>,
        device: &mut XdpDevice,
    ) -> Result<()> {
        if active {
            self.idle_rounds = 0;
            return Ok(());
        }
        self.idle_rounds += 1;
        if self.idle_rounds < self.threshold.get() {
            return Ok(());
        }
        self.idle_rounds = 0;
        let delay = shared.borrow_mut().idle_delay()?;
        if delay.is_zero() {
            return Ok(());
        }
        tokio::select! {
            ready = self.rx.readable() => {
                let mut guard = ready.context("wait for AF_XDP RX")?;
                ensure!(!guard.ready().is_error() && !guard.ready().is_read_closed(),
                    "AF_XDP RX descriptor failed or closed");
                // A bounded round need not drain the ring. Clear only after
                // observing it empty with this guard, then always tick again
                // before sleeping to catch arrivals racing the clear.
                device.progress()?;
                if device.packet_socket().frame_counts().rx_ready == 0 {
                    guard.clear_ready();
                } else {
                    shared.borrow_mut().statistics.rx_wakes += 1;
                }
            }
            () = self.wake.notified() => shared.borrow_mut().statistics.software_wakes += 1,
            () = tokio::time::sleep(delay) => shared.borrow_mut().statistics.timer_wakes += 1,
        }
        Ok(())
    }
}

impl Shared {
    fn idle_delay(&mut self) -> Result<Duration> {
        let now = Instant::now();
        let timestamp = StackInstant::from_micros(
            i64::try_from(now.duration_since(self.started).as_micros())
                .context("reactor clock overflow")?,
        );
        let mut delay = MAX_IDLE_WAIT;
        if let Some(stack) = self.interface.poll_delay(timestamp, &self.sockets) {
            delay = delay.min(Duration::from_micros(stack.total_micros()));
        }
        for orphan in &self.orphans {
            delay = delay.min(orphan.deadline.saturating_duration_since(now));
        }
        Ok(delay)
    }
}
