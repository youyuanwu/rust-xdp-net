//! Executor services for one queue. No worker-local type needs to be `Send`.

use atomic_waker::AtomicWaker;
use std::{
    io,
    os::fd::BorrowedFd,
    sync::atomic::{AtomicBool, Ordering},
    task::{Context, Poll},
    time::Instant,
};

/// Descriptor readiness and monotonic timers for a [`super::NetworkPoller`].
pub trait Runtime {
    /// Worker-local readiness registration for the AF_XDP socket.
    type Notifier: FdNotifier;
    /// Cancellable future that completes at a monotonic deadline.
    type Timer: Future<Output = ()>;

    /// The clock used for stack progress and timer deadlines.
    fn now(&self) -> Instant {
        Instant::now()
    }

    /// Watch a nonblocking AF_XDP socket for readability. Own any duplicate
    /// needed for registration, deregister on drop, and never read the fd.
    fn register(&self, fd: BorrowedFd<'_>) -> io::Result<Self::Notifier>;

    /// Return a timer cancelled by dropping it.
    fn sleep_until(&self, deadline: Instant) -> Self::Timer;
}

/// Read readiness for one AF_XDP queue, independent of the executor.
pub trait FdNotifier {
    /// Register `cx` before returning `Pending`. On readiness, call `check`
    /// once and return its result. Only clear the observed edge if `check`
    /// reports `Ok(false)` (empty RX ring). Do not clear on error or discard
    /// a newer edge. The poller rechecks the ring before parking again.
    fn poll_readable(
        &mut self,
        cx: &mut Context<'_>,
        check: impl FnOnce() -> anyhow::Result<bool>,
    ) -> Poll<anyhow::Result<bool>>;
}

/// A coalescing, single-consumer wake for socket operations and ARP copies.
#[derive(Default)]
pub(crate) struct Signal {
    pending: AtomicBool,
    waker: AtomicWaker,
}

impl Signal {
    pub(crate) fn notify(&self) {
        if !self.pending.swap(true, Ordering::Release) {
            self.waker.wake();
        }
    }

    pub(crate) fn poll(&self, cx: &mut Context<'_>) -> Poll<()> {
        // Register first so a racing producer either wakes us or leaves a permit.
        self.waker.register(cx.waker());
        if self.pending.swap(false, Ordering::Acquire) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }

    pub(super) fn unregister(&self) {
        self.waker.take();
    }
}
