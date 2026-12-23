use super::*;
use smoltcp::{
    iface::{Config, Interface},
    phy::{Loopback, Medium},
    time::Instant as StackInstant,
    wire::EthernetAddress,
};
use std::{
    cell::Cell,
    io,
    os::fd::BorrowedFd,
    rc::Rc,
    sync::atomic::{AtomicUsize, Ordering},
    task::{Wake as TaskWake, Waker},
};

struct TestRuntime {
    clock: Rc<Cell<Instant>>,
    sleeper: Rc<RefCell<Option<Waker>>>,
}

impl Runtime for TestRuntime {
    type Notifier = TestRx;
    type Timer = TestTimer;

    fn now(&self) -> Instant {
        self.clock.get()
    }

    fn register(&self, _: BorrowedFd<'_>) -> io::Result<TestRx> {
        Ok(TestRx(Signal::default()))
    }

    fn sleep_until(&self, deadline: Instant) -> TestTimer {
        TestTimer {
            clock: self.clock.clone(),
            sleeper: self.sleeper.clone(),
            deadline,
        }
    }
}

struct TestTimer {
    clock: Rc<Cell<Instant>>,
    sleeper: Rc<RefCell<Option<Waker>>>,
    deadline: Instant,
}

impl Future for TestTimer {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.clock.get() >= self.deadline {
            Poll::Ready(())
        } else {
            self.sleeper.replace(Some(cx.waker().clone()));
            Poll::Pending
        }
    }
}

impl Drop for TestTimer {
    fn drop(&mut self) {
        self.sleeper.take();
    }
}

struct TestRx(Signal);

impl FdNotifier for TestRx {
    fn poll_readable(
        &mut self,
        cx: &mut Context<'_>,
        check: impl FnOnce() -> Result<bool>,
    ) -> Poll<Result<bool>> {
        self.0.poll(cx).map(|()| check())
    }
}

#[derive(Default)]
struct WakeCounter(AtomicUsize);

impl TaskWake for WakeCounter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn fixture(threshold: u32) -> (TestRuntime, IdleWait<TestRuntime>, RefCell<Shared>) {
    let runtime = TestRuntime {
        clock: Rc::new(Cell::new(Instant::now())),
        sleeper: Rc::default(),
    };
    let wait = IdleWait::new(
        NonZeroU32::new(threshold).unwrap(),
        TestRx(Signal::default()),
        Arc::default(),
    );
    let mut device = Loopback::new(Medium::Ethernet);
    let interface = Interface::new(
        Config::new(EthernetAddress([2, 0, 0, 0, 0, 1]).into()),
        &mut device,
        StackInstant::ZERO,
    );
    (runtime, wait, RefCell::new(Shared::new(interface)))
}

#[test]
fn active_turn_resets_threshold_and_spurious_polls_preserve_deadline() -> Result<()> {
    let (runtime, mut wait, shared) = fixture(2);
    let start = runtime.now();
    let mut cx = Context::from_waker(Waker::noop());
    assert!(!wait.arm(&runtime, start, false, &shared));
    assert!(!wait.arm(&runtime, start, true, &shared));
    assert!(!wait.arm(&runtime, start, false, &shared));
    assert!(wait.arm(&runtime, start, false, &shared));
    for ms in [0, 4, 9] {
        runtime.clock.set(start + Duration::from_millis(ms));
        assert!(wait.poll_sources(&mut cx, || unreachable!())?.is_pending());
    }
    runtime.clock.set(start + Duration::from_millis(10));
    runtime.sleeper.take().unwrap().wake();
    assert_eq!(
        wait.poll_sources(&mut cx, || unreachable!())?,
        Poll::Ready(Wake::Timer)
    );
    Ok(())
}

#[test]
fn software_wakes_survive_registration_race_and_cancel_the_timer() -> Result<()> {
    let (runtime, mut wait, shared) = fixture(1);
    let counter = Arc::new(WakeCounter::default());
    let waker = Waker::from(counter.clone());
    let mut cx = Context::from_waker(&waker);
    wait.wake.notify();
    wait.wake.notify();
    assert!(wait.arm(&runtime, runtime.now(), false, &shared));
    assert_eq!(
        wait.poll_sources(&mut cx, || unreachable!())?,
        Poll::Ready(Wake::Software)
    );

    assert!(wait.arm(&runtime, runtime.now(), false, &shared));
    assert!(wait.poll_sources(&mut cx, || unreachable!())?.is_pending());
    let wake = wait.wake.clone();
    std::thread::spawn(move || wake.notify()).join().unwrap();
    assert_eq!(counter.0.load(Ordering::Relaxed), 1);
    assert_eq!(
        wait.poll_sources(&mut cx, || unreachable!())?,
        Poll::Ready(Wake::Software)
    );
    assert!(runtime.sleeper.borrow().is_none());
    Ok(())
}

#[test]
fn rx_rechecks_stale_edges_and_propagates_drain_failure() -> Result<()> {
    let (runtime, mut wait, shared) = fixture(1);
    let mut cx = Context::from_waker(Waker::noop());
    for received in [false, true] {
        assert!(wait.arm(&runtime, runtime.now(), false, &shared));
        assert!(wait.poll_sources(&mut cx, || unreachable!())?.is_pending());
        wait.rx.0.notify();
        assert_eq!(
            wait.poll_sources(&mut cx, || Ok(received))?,
            Poll::Ready(Wake::Rx(received))
        );
        assert!(runtime.sleeper.borrow().is_none());
    }
    assert!(wait.arm(&runtime, runtime.now(), false, &shared));
    wait.rx.0.notify();
    let err = wait
        .poll_sources(&mut cx, || anyhow::bail!("queue failure"))
        .unwrap_err();
    assert_eq!(err.root_cause().to_string(), "queue failure");
    Ok(())
}
