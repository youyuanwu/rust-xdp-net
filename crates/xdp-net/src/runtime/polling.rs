use super::{FdNotifier, Reactor, ReactorHandle, Runtime, Shared, Signal, yield_now};
use crate::XdpDevice;
use anyhow::{Context as _, Result};
use std::{
    cell::RefCell,
    future::poll_fn,
    num::NonZeroU32,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::{Duration, Instant},
};

#[cfg(test)]
mod tests;

const MAX_IDLE_WAIT: Duration = Duration::from_millis(10);

/// Scheduling policy for one worker. Waiting uses AF_XDP socket
/// readiness, not direct NIC interrupt control. Both waiting modes schedule
/// a safety recheck after 10 ms at most, not a guarantee of wakeup latency.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PollMode {
    /// Continuously poll, yielding to other local tasks after every round.
    #[default]
    Busy,
    /// Wait after the first idle round.
    Interrupt,
    /// Poll through short idle periods before waiting for socket readiness.
    Adaptive {
        /// Consecutive idle rounds before waiting, not packets or microseconds.
        idle_poll_threshold: NonZeroU32,
    },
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

/// Drives a reactor with worker-local readiness and timers. Construct and
/// drive it on the owning thread. No background task is created.
///
/// ```
/// use xdp_net::{PollMode, XdpDevice, runtime::{NetworkPoller, Reactor, Runtime}};
///
/// async fn drive<R: Runtime>(runtime: R, reactor: Reactor) -> anyhow::Result<XdpDevice> {
///     let network = NetworkPoller::new(runtime, reactor, PollMode::Interrupt)?;
///     // Run application tasks on the same executor using reactor.handle()
///     // obtained before the move, or network.handle() before run().
///     network.run().await
/// }
/// ```
pub struct NetworkPoller<R: Runtime> {
    // Deregister before the device and runtime are released.
    wait: Option<IdleWait<R>>,
    reactor: Reactor,
    runtime: R,
}

impl<R: Runtime> NetworkPoller<R> {
    /// Register the queue before starting application tasks. Busy polling
    /// requires neither fd registration nor timer creation.
    pub fn new(runtime: R, reactor: Reactor, mode: PollMode) -> Result<Self> {
        let wait = if let Some(threshold) = mode.idle_threshold() {
            let device = reactor.device.as_ref().expect("reactor owns its device");
            let rx = runtime
                .register(device.packet_socket().readiness_fd()?)
                .context("register AF_XDP RX readiness")?;
            let wake = device.arp_wake().unwrap_or_default();
            reactor.handle.shared.borrow_mut().wake = Some(wake.clone());
            Some(IdleWait::new(threshold, rx, wake))
        } else {
            None
        };
        // A virtual clock may have a different origin. Preserve stack time
        // already elapsed between reactor construction and registration.
        {
            let mut shared = reactor.handle.shared.borrow_mut();
            shared.started = runtime
                .now()
                .checked_sub(shared.started.elapsed())
                .context("reactor clock origin overflow")?;
        }
        Ok(Self {
            wait,
            reactor,
            runtime,
        })
    }

    /// Obtain a thread-local socket handle for the reactor driven by this poller.
    pub fn handle(&self) -> ReactorHandle {
        self.reactor.handle()
    }

    /// True after shutdown has been requested and all TX frames reclaimed.
    pub fn is_finished(&self) -> bool {
        self.reactor.finished(true)
    }

    /// Drive a bounded turn. On `Ready`, check [`Self::is_finished`], then
    /// yield and reschedule if not finished. `Pending` registers all wake
    /// sources. An error is terminal and wakes outstanding socket operations.
    pub fn poll_network(&mut self, cx: &mut Context<'_>) -> Result<Poll<()>> {
        self.poll_turn(cx).inspect_err(|e| self.reactor.fail(e))
    }

    fn poll_turn(&mut self, cx: &mut Context<'_>) -> Result<Poll<()>> {
        if let Some(wait) = &mut self.wait
            && wait.timer.is_some()
            && wait.poll_wake(cx, &mut self.reactor)?.is_pending()
        {
            return Ok(Poll::Pending);
        }
        let now = self.runtime.now();
        let active = self.reactor.tick(now)?;
        if let Some(wait) = &mut self.wait
            && wait.arm(&self.runtime, now, active, &self.reactor.handle.shared)
        {
            return wait.poll_wake(cx, &mut self.reactor);
        }
        Ok(Poll::Ready(()))
    }

    /// Run until shutdown, draining TX and returning the device as in
    /// [`Reactor::run`]. Dropping the future cancels without draining.
    pub async fn run(mut self) -> Result<XdpDevice> {
        self.drive(true).await?;
        Ok(self.reactor.device.take().expect("device is present"))
    }

    #[cfg(feature = "tokio")]
    pub(crate) async fn run_retaining_device(mut self) -> (XdpDevice, Result<()>) {
        // The runner cancels local tasks before draining this retained device.
        let result = self.drive(false).await;
        let device = self.reactor.device.take().expect("device is present");
        self.reactor.handle.record_device_statistics(&device);
        (device, result)
    }

    async fn drive(&mut self, drain_tx: bool) -> Result<()> {
        loop {
            poll_fn(|cx| match self.poll_network(cx) {
                Ok(status) => status.map(Ok),
                Err(error) => Poll::Ready(Err(error)),
            })
            .await?;
            if self.reactor.finished(drain_tx) {
                return Ok(());
            }
            yield_now().await;
        }
    }
}

struct IdleWait<R: Runtime> {
    threshold: NonZeroU32,
    idle_rounds: u32,
    rx: R::Notifier,
    wake: Arc<Signal>,
    timer: Option<Pin<Box<R::Timer>>>,
}

impl<R: Runtime> IdleWait<R> {
    fn new(threshold: NonZeroU32, rx: R::Notifier, wake: Arc<Signal>) -> Self {
        Self {
            threshold,
            idle_rounds: 0,
            rx,
            wake,
            timer: None,
        }
    }

    fn arm(&mut self, runtime: &R, now: Instant, active: bool, shared: &RefCell<Shared>) -> bool {
        if active || shared.borrow().shutdown {
            self.idle_rounds = 0;
            return false;
        }
        self.idle_rounds += 1;
        if self.idle_rounds < self.threshold.get() {
            return false;
        }
        self.idle_rounds = 0;
        let delay = shared.borrow_mut().idle_delay();
        if delay.is_zero() {
            return false;
        }
        self.timer = Some(Box::pin(runtime.sleep_until(now + delay)));
        true
    }

    fn poll_wake(&mut self, cx: &mut Context<'_>, reactor: &mut Reactor) -> Result<Poll<()>> {
        let device = reactor.device.as_mut().expect("reactor owns its device");
        let result = self.poll_sources(cx, || {
            device.progress()?;
            Ok(device.packet_socket().frame_counts().rx_ready != 0)
        })?;
        let Poll::Ready(reason) = result else {
            return Ok(Poll::Pending);
        };
        let stats = &mut reactor.handle.shared.borrow_mut().statistics;
        match reason {
            Wake::Rx(true) => stats.rx_wakes += 1,
            Wake::Rx(false) => {}
            Wake::Software => stats.software_wakes += 1,
            Wake::Timer => stats.timer_wakes += 1,
        }
        Ok(Poll::Ready(()))
    }

    fn poll_sources(
        &mut self,
        cx: &mut Context<'_>,
        check: impl FnOnce() -> Result<bool>,
    ) -> Result<Poll<Wake>> {
        let reason = if self.wake.poll(cx).is_ready() {
            Wake::Software
        } else if let Poll::Ready(received) = self.rx.poll_readable(cx, check) {
            Wake::Rx(received.context("wait for AF_XDP RX")?)
        } else if self
            .timer
            .as_mut()
            .expect("wait has a timer")
            .as_mut()
            .poll(cx)
            .is_ready()
        {
            Wake::Timer
        } else {
            return Ok(Poll::Pending);
        };
        self.timer = None;
        self.wake.unregister();
        Ok(Poll::Ready(reason))
    }
}

impl<R: Runtime> Drop for IdleWait<R> {
    fn drop(&mut self) {
        self.wake.unregister();
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Wake {
    Rx(bool),
    Software,
    Timer,
}

impl Shared {
    fn idle_delay(&mut self) -> Duration {
        let mut delay = MAX_IDLE_WAIT;
        if let Some(stack) = self.interface.poll_delay(self.stack_time, &self.sockets) {
            delay = delay.min(Duration::from_micros(stack.total_micros()));
        }
        // Orphan deadlines, unlike stack time, use the wall clock.
        let wall = Instant::now();
        for orphan in &self.orphans {
            delay = delay.min(orphan.deadline.saturating_duration_since(wall));
        }
        delay
    }
}
