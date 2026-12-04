//! Queue workers for the test fixture, not a production worker runtime.
//! Socket construction is serialized through readiness acknowledgments so libxdp
//! never races two initial attachments. Packet processing then runs independently.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, SyncSender, TryRecvError, TrySendError},
    },
    thread::{self, JoinHandle, ThreadId},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use xdp_net::{
    Counters, FrameCounts, POOL_SIZE, PacketSocket, XdpMode,
    arp::{ArpFanout, ArpStats},
};

use super::{TcpReport, echo_received, pattern};
use crate::{NamespaceGuard, Network, packet::Verifier, packets::check_recovered};

pub(super) const CONTROL_TIMEOUT: Duration = Duration::from_secs(3);

/// A snapshot taken by the owning worker, also returned after final TX draining.
#[derive(Clone, Copy, Debug)]
pub struct WorkerReport {
    pub queue: usize,
    pub thread_id: ThreadId,
    pub paused: bool,
    pub rounds: u64,
    pub frames: FrameCounts,
    pub counters: Counters,
    pub arp: ArpStats,
    pub tcp: Option<TcpReport>,
}

#[derive(Debug)]
pub(super) enum Command {
    Prepare { tag: u8, phase: u8, count: usize },
    Pause,
    Resume,
    Snapshot,
    Finish,
    Stop,
    Release,
    Fail,
}

#[derive(Debug)]
pub(super) enum Event {
    Ready(WorkerReport),
    Prepared,
    Report(WorkerReport),
    Drained,
}

struct Worker {
    queue: usize,
    commands: SyncSender<Command>,
    events: Receiver<Event>,
    thread: Option<JoinHandle<Result<WorkerReport>>>,
    report: Option<WorkerReport>,
    error: Option<String>,
    drained: bool,
}

impl Worker {
    fn request(&self, command: Command) -> Result<Event> {
        self.commands
            .try_send(command)
            .with_context(|| format!("queue {} control send failed", self.queue))?;
        self.events
            .recv_timeout(CONTROL_TIMEOUT)
            .with_context(|| format!("queue {} control response missing", self.queue))
    }

    fn signal_stop(&self, failed: &AtomicBool) -> Result<()> {
        if self.thread.as_ref().is_none_or(|task| task.is_finished()) {
            return Ok(());
        }
        match self.commands.try_send(Command::Stop) {
            Ok(()) | Err(TrySendError::Disconnected(_)) => Ok(()),
            Err(error @ TrySendError::Full(_)) => {
                failed.store(true, Ordering::SeqCst);
                Err(error).with_context(|| format!("queue {} stop channel full", self.queue))
            }
        }
    }

    fn join(&mut self, failed: &AtomicBool) -> Result<WorkerReport> {
        let Some(task) = &self.thread else {
            if let Some(error) = &self.error {
                bail!("{error}");
            }
            return self.report.context("worker has no stored result");
        };
        let started = Instant::now();
        while !task.is_finished() {
            if started.elapsed() >= CONTROL_TIMEOUT {
                failed.store(true, Ordering::SeqCst);
                // Rust cannot kill one thread. Never detach a stuck namespace owner.
                eprintln!(
                    "queue {} failed to stop; aborting test process for supervisor cleanup",
                    self.queue
                );
                std::process::abort();
            }
            thread::sleep(Duration::from_millis(1));
        }
        let result = self
            .thread
            .take()
            .context("missing worker thread")?
            .join()
            .map_err(|panic| anyhow::anyhow!("queue {} worker panicked: {panic:?}", self.queue))
            .and_then(|result| {
                result.with_context(|| format!("queue {} worker failed", self.queue))
            });
        match result {
            Ok(report) => {
                self.report = Some(report);
                Ok(report)
            }
            Err(error) => {
                self.error = Some(format!("{error:#}"));
                Err(error)
            }
        }
    }
}

/// Two queue-owning threads with bounded typed control and RAII shutdown.
///
/// Only configuration, typed control/reports, and bounded ARP copies cross
/// threads. Each worker enters the fixture namespace and creates, polls,
/// drains, and drops its own socket and UMEM.
/// A stuck thread aborts the test process after the join deadline, allowing the
/// nextest supervisor to clean up instead of detaching a live namespace owner.
pub struct Workers {
    workers: Vec<Worker>,
    failed: Arc<AtomicBool>,
    tcp: bool,
}

impl Workers {
    pub fn start(network: &Network) -> Result<Self> {
        Self::start_inner(network, None, false)
    }

    /// Create a reactor/listener/application on each queue's owning thread.
    pub fn start_tcp(network: &Network) -> Result<Self> {
        Self::start_inner(network, None, true)
    }

    pub fn start_tcp_failing(network: &Network, queue: usize) -> Result<Self> {
        ensure!(queue < 2, "startup failure queue must be 0 or 1");
        Self::start_inner(network, Some(queue), true)
    }

    /// Fail after the selected worker binds its socket, before reporting ready.
    pub fn start_failing(network: &Network, queue: usize) -> Result<Self> {
        ensure!(queue < 2, "startup failure queue must be 0 or 1");
        Self::start_inner(network, Some(queue), false)
    }

    fn start_inner(network: &Network, fail_queue: Option<usize>, tcp: bool) -> Result<Self> {
        ensure!(
            network.namespace_names().len() == if tcp { 2 } else { 1 },
            "workers require the matching raw/TCP topology"
        );
        let namespace = if tcp {
            &network.server
        } else {
            &network.namespace_names()[0]
        };
        let mut fanouts = if tcp {
            ArpFanout::new(&[0, 1])?
        } else {
            vec![]
        }
        .into_iter();
        let mut group = Self {
            workers: Vec::new(),
            failed: Arc::new(AtomicBool::new(false)),
            tcp,
        };
        let startup = (|| -> Result<()> {
            for queue in 0..2 {
                let namespace = namespace.clone();
                let fanout = if tcp {
                    Some(fanouts.next().context("missing ARP endpoint")?)
                } else {
                    None
                };
                let failed = group.failed.clone();
                let (commands, receive_commands) = mpsc::sync_channel(4);
                let (events, receive_events) = mpsc::sync_channel(1);
                let task = thread::Builder::new()
                    .name(format!("xdp-queue-{queue}"))
                    .spawn(move || {
                        let result = if let Some(fanout) = fanout {
                            super::tcp::run(
                                &namespace,
                                queue,
                                fail_queue == Some(queue),
                                fanout,
                                receive_commands,
                                events,
                                &failed,
                            )
                        } else {
                            run(
                                &namespace,
                                queue,
                                fail_queue == Some(queue),
                                receive_commands,
                                events,
                                &failed,
                            )
                        };
                        if result.is_err() {
                            failed.store(true, Ordering::SeqCst);
                        }
                        result
                    })?;
                group.workers.push(Worker {
                    queue,
                    commands,
                    events: receive_events,
                    thread: Some(task),
                    report: None,
                    error: None,
                    drained: false,
                });
                match group.workers[queue].events.recv_timeout(CONTROL_TIMEOUT)? {
                    Event::Ready(report) => {
                        ensure!(report.queue == queue, "wrong worker reported ready")
                    }
                    event => bail!("unexpected queue {queue} readiness event: {event:?}"),
                }
            }
            Ok(())
        })();
        if let Err(error) = startup {
            return match group.shutdown() {
                Ok(_) => Err(error),
                Err(cleanup) => Err(error.context(format!("startup rollback: {cleanup:#}"))),
            };
        }
        Ok(group)
    }

    fn worker(&self, queue: usize) -> Result<&Worker> {
        self.workers.get(queue).context("unknown worker queue")
    }

    pub fn prepare(&self, queue: usize, tag: u8, phase: u8, count: usize) -> Result<()> {
        ensure!(!self.tcp, "prepare applies only to raw transfers");
        ensure!(count > 0, "worker traffic count must be nonzero");
        match self
            .worker(queue)?
            .request(Command::Prepare { tag, phase, count })?
        {
            Event::Prepared => Ok(()),
            event => bail!("unexpected queue {queue} prepare response: {event:?}"),
        }
    }

    fn report(&self, queue: usize, command: Command) -> Result<WorkerReport> {
        match self.worker(queue)?.request(command)? {
            Event::Report(report) => Ok(report),
            event => bail!("unexpected queue {queue} report response: {event:?}"),
        }
    }

    /// Acknowledges that this worker no longer consumes RX or advances its rings.
    pub fn pause(&self, queue: usize) -> Result<WorkerReport> {
        self.report(queue, Command::Pause)
    }

    pub fn resume(&self, queue: usize) -> Result<WorkerReport> {
        self.report(queue, Command::Resume)
    }

    pub fn snapshot(&self, queue: usize) -> Result<WorkerReport> {
        self.report(queue, Command::Snapshot)
    }

    /// Wait for the prepared transfer and TX completions, then reclaim its verifier.
    pub fn finish(&self, queue: usize) -> Result<WorkerReport> {
        ensure!(!self.tcp, "finish applies only to raw transfers");
        self.report(queue, Command::Finish)
    }

    /// Surface an early exit while a peer transfer is waiting for replies.
    pub fn check(&mut self) -> Result<()> {
        for worker in &mut self.workers {
            if worker
                .thread
                .as_ref()
                .is_some_and(|task| task.is_finished())
            {
                self.failed.store(true, Ordering::SeqCst);
                worker.join(&self.failed)?;
                let message = format!(
                    "queue {} stopped before shutdown was requested",
                    worker.queue
                );
                worker.error = Some(message.clone());
                bail!("{message}");
            }
        }
        Ok(())
    }

    /// Inject an unexpected worker error; the group must subsequently fail shutdown.
    pub fn fail(&self, queue: usize) -> Result<()> {
        self.worker(queue)?.request(Command::Fail)?;
        bail!("injected queue {queue} failure unexpectedly acknowledged")
    }

    /// Stop one worker without stopping the other queue.
    pub fn stop(&mut self, queue: usize) -> Result<WorkerReport> {
        ensure!(!self.tcp, "TCP workers must stop as a group");
        self.worker(queue)?.signal_stop(&self.failed)?;
        self.workers
            .get_mut(queue)
            .context("unknown worker queue")?
            .join(&self.failed)
    }

    /// Broadcast stop before joining, preserving every worker/cleanup error.
    pub fn shutdown(&mut self) -> Result<Vec<WorkerReport>> {
        let mut errors = Vec::new();
        for worker in &self.workers {
            if let Err(error) = worker.signal_stop(&self.failed) {
                errors.push(format!("{error:#}"));
            }
        }
        if self.tcp {
            // Keep every ARP endpoint alive until every reactor has stopped polling.
            for worker in &mut self.workers {
                if worker.thread.is_none() || worker.drained {
                    continue;
                }
                match worker.events.recv_timeout(CONTROL_TIMEOUT * 2) {
                    Ok(Event::Drained) => worker.drained = true,
                    event => errors.push(format!(
                        "queue {} missing TCP drain acknowledgment: {event:?}",
                        worker.queue
                    )),
                }
            }
            for worker in &self.workers {
                if worker.thread.is_some()
                    && worker.drained
                    && let Err(error) = worker.commands.try_send(Command::Release)
                {
                    errors.push(format!("queue {} release failed: {error}", worker.queue));
                }
            }
        }
        let mut reports = Vec::new();
        for worker in &mut self.workers {
            match worker.join(&self.failed) {
                Ok(report) => reports.push(report),
                Err(error) => errors.push(format!("{error:#}")),
            }
        }
        ensure!(
            errors.is_empty(),
            "worker shutdown failed: {}",
            errors.join("; ")
        );
        Ok(reports)
    }
}

impl Drop for Workers {
    fn drop(&mut self) {
        if self.workers.iter().any(|worker| worker.thread.is_some())
            && let Err(error) = self.shutdown()
        {
            eprintln!("{error:#}");
            if !thread::panicking() {
                panic!("queue worker cleanup failed");
            }
        }
    }
}

struct Transfer {
    verifier: Verifier,
    tag: u8,
    phase: u8,
    count: usize,
    completed: u64,
    finishing: bool,
    started: Instant,
}

fn run(
    namespace: &str,
    queue: usize,
    fail_startup: bool,
    commands: Receiver<Command>,
    events: SyncSender<Event>,
    failed: &AtomicBool,
) -> Result<WorkerReport> {
    let _entered = NamespaceGuard::enter(namespace)?;
    let mut socket = PacketSocket::open_on_queue("xdp-rx", queue.try_into()?, XdpMode::Native)?;
    ensure!(!fail_startup, "injected queue {queue} startup failure");
    let (mut paused, mut rounds) = (false, 0);
    let snapshot = |socket: &PacketSocket, paused, rounds| WorkerReport {
        queue,
        thread_id: thread::current().id(),
        paused,
        rounds,
        frames: socket.frame_counts(),
        counters: socket.counters(),
        arp: ArpStats::default(),
        tcp: None,
    };
    events.try_send(Event::Ready(snapshot(&socket, paused, rounds)))?;
    let mut transfer: Option<Transfer> = None;
    while !failed.load(Ordering::SeqCst) {
        match commands.try_recv() {
            Ok(Command::Prepare { tag, phase, count }) => {
                ensure!(transfer.is_none(), "queue {queue} already has a transfer");
                transfer = Some(Transfer {
                    verifier: Verifier::new(pattern(tag, phase, 0), count),
                    tag,
                    phase,
                    count,
                    completed: socket.counters().tx_completed + count as u64,
                    finishing: false,
                    started: Instant::now(),
                });
                events.try_send(Event::Prepared)?;
            }
            Ok(command @ (Command::Pause | Command::Resume | Command::Snapshot)) => {
                match command {
                    Command::Pause => paused = true,
                    Command::Resume => paused = false,
                    _ => {}
                }
                events.try_send(Event::Report(snapshot(&socket, paused, rounds)))?;
            }
            Ok(Command::Finish) => {
                ensure!(!paused, "cannot finish paused queue {queue}");
                transfer.as_mut().context("no prepared transfer")?.finishing = true;
            }
            Ok(Command::Stop) => break,
            Ok(Command::Fail) => bail!("injected queue {queue} worker failure"),
            Ok(Command::Release) => bail!("unexpected release for raw queue {queue}"),
            Err(TryRecvError::Disconnected) => bail!("queue {queue} controller disconnected"),
            Err(TryRecvError::Empty) => {}
        }
        if !paused {
            if let Some(work) = &mut transfer {
                ensure!(
                    work.started.elapsed() < Duration::from_secs(10),
                    "queue {queue} transfer deadline"
                );
                echo_received(
                    &mut socket,
                    &mut work.verifier,
                    pattern(work.tag, work.phase, 1),
                )?;
                if work.finishing
                    && work.verifier.received() == work.count
                    && socket.counters().tx_completed == work.completed
                {
                    check_recovered(&socket)?;
                    events.try_send(Event::Report(snapshot(&socket, paused, rounds)))?;
                    transfer = None;
                }
            } else {
                socket.progress()?;
                ensure!(
                    socket.frame_counts().rx_ready == 0,
                    "queue {queue} received traffic without a prepared transfer"
                );
            }
            rounds += 1;
        }
        thread::sleep(Duration::from_micros(if paused { 1000 } else { 50 }));
    }
    let started = Instant::now();
    loop {
        socket.progress()?;
        while socket.receive()?.is_some() {}
        if socket.frame_counts().tx_free == POOL_SIZE {
            break;
        }
        ensure!(
            started.elapsed() < CONTROL_TIMEOUT,
            "queue {queue} TX drain deadline"
        );
        thread::yield_now();
    }
    socket.progress()?;
    check_recovered(&socket)?;
    Ok(snapshot(&socket, paused, rounds))
}
