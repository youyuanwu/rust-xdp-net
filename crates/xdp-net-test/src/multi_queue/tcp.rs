//! Worker-local TCP applications. Only configuration/control/ARP copies cross threads.

use std::{
    cell::Cell,
    future::{Future, poll_fn},
    net::SocketAddrV4,
    rc::Rc,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc::{Receiver, SyncSender, TryRecvError},
    },
    task::Poll,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail, ensure};
use futures_util::io::{AsyncReadExt, AsyncWriteExt};
use smoltcp::{
    iface::{Config, Interface},
    time::Instant as StackInstant,
    wire::{EthernetAddress, IpCidr, Ipv4Address},
};
use tokio::{
    task::{JoinSet, LocalSet},
    time::timeout,
};
use xdp_net::{
    XdpDevice, XdpMode,
    arp::ArpFanout,
    runtime::{Reactor, ReactorHandle},
    tcp::{TcpListener, TcpOptions, TcpStream},
};

use super::workers::{CONTROL_TIMEOUT, Command, Event, WorkerReport};
use crate::{CLIENT, NamespaceGuard, packets::check_ownership};

#[derive(Clone, Copy, Debug)]
pub struct TcpFlowReport {
    pub peer: SocketAddrV4,
    pub bytes: usize,
}

/// Bounded per-flow evidence, not an unbounded packet trace.
#[derive(Clone, Copy, Debug, Default)]
pub struct TcpReport {
    pub accepted: usize,
    pub closed: usize,
    pub bytes: usize,
    pub sockets: usize,
    pub heartbeat: u64,
    pub max_timer_gap: Duration,
    pub rx_dropped: u64,
    pub rx_ring_full: u64,
    pub flows: [Option<TcpFlowReport>; 16],
}

pub(super) fn run(
    namespace: &str,
    queue: usize,
    fail_startup: bool,
    fanout: ArpFanout,
    commands: Receiver<Command>,
    events: SyncSender<Event>,
    failed: &AtomicBool,
) -> Result<WorkerReport> {
    let _entered = NamespaceGuard::enter(namespace)?;
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?
        .block_on(LocalSet::new().run_until(run_local(
            queue,
            fail_startup,
            fanout,
            commands,
            events,
            failed,
        )))
}

async fn run_local(
    queue: usize,
    fail_startup: bool,
    fanout: ArpFanout,
    commands: Receiver<Command>,
    events: SyncSender<Event>,
    failed: &AtomicBool,
) -> Result<WorkerReport> {
    let mut device = XdpDevice::open_on_queue("server0", queue.try_into()?, XdpMode::Native)?
        .with_arp_fanout(fanout)?;
    ensure!(!fail_startup, "injected queue {queue} TCP startup failure");
    let mut config = Config::new(EthernetAddress([2, 0, 0, 0, 0, 2]).into());
    config.random_seed =
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64 ^ queue as u64;
    let mut interface = Interface::new(config, &mut device, StackInstant::ZERO);
    interface.update_ip_addrs(|addresses| {
        addresses
            .push(IpCidr::new(Ipv4Address::new(192, 0, 2, 2).into(), 24))
            .expect("one IP fits");
    });
    let reactor = Reactor::new(device, interface);
    let handle = reactor.handle();
    let paused = Rc::new(Cell::new(false));
    let mut reactor = std::pin::pin!(reactor.run());
    let driving = poll_fn(|cx| {
        if paused.get() {
            Poll::Pending
        } else {
            reactor.as_mut().poll(cx)
        }
    });
    let application = application(queue, &handle, &paused, &commands, &events, failed);
    let (device, mut report) = tokio::try_join!(driving, application)?;
    check_ownership(device.packet_socket())?;
    ensure!(
        handle.socket_count() == 0,
        "queue {queue} retained TCP sockets"
    );
    report.frames = device.packet_socket().frame_counts();
    report.counters = device.packet_socket().counters();
    report.arp = device.arp_stats();
    let kernel = device.packet_socket().kernel_statistics()?;
    ensure!(
        kernel.rx_invalid_descs() == 0 && kernel.tx_invalid_descs() == 0,
        "queue {queue}: invalid descriptors: {kernel:?}"
    );
    let tcp = report.tcp.as_mut().context("missing final TCP report")?;
    tcp.sockets = 0;
    tcp.rx_dropped = kernel.rx_dropped();
    tcp.rx_ring_full = kernel.rx_ring_full();
    ensure!(
        report.counters.tx_queued == report.counters.tx_completed,
        "queue {queue} incomplete TX"
    );
    events.try_send(Event::Drained)?;
    ensure!(
        matches!(
            commands.recv_timeout(CONTROL_TIMEOUT * 2)?,
            Command::Release
        ),
        "queue {queue}: missing group release after TCP drain"
    );
    println!("PASS: TCP worker final report: {report:?}");
    Ok(report)
}

fn snapshot(
    queue: usize,
    handle: &ReactorHandle,
    paused: bool,
    mut tcp: TcpReport,
) -> WorkerReport {
    let statistics = handle.statistics();
    tcp.sockets = handle.socket_count();
    WorkerReport {
        queue,
        thread_id: thread::current().id(),
        paused,
        rounds: statistics.rounds,
        frames: statistics.frames,
        counters: statistics.counters,
        arp: statistics.arp,
        tcp: Some(tcp),
    }
}

async fn application(
    queue: usize,
    handle: &ReactorHandle,
    paused: &Cell<bool>,
    commands: &Receiver<Command>,
    events: &SyncSender<Event>,
    failed: &AtomicBool,
) -> Result<WorkerReport> {
    let mut listener = TcpListener::bind(handle, 8000, 8, TcpOptions::default())?;
    let mut tcp = TcpReport::default();
    let mut tasks = JoinSet::new();
    events.try_send(Event::Ready(snapshot(queue, handle, false, tcp)))?;
    let mut timer = tokio::time::interval(Duration::from_millis(1));
    let mut last_tick = Instant::now();
    loop {
        tokio::select! {
            _ = timer.tick() => {
                let now = Instant::now();
                tcp.max_timer_gap = tcp.max_timer_gap.max(now - last_tick);
                tcp.heartbeat += 1;
                last_tick = now;
                ensure!(!failed.load(Ordering::SeqCst), "queue {queue}: worker group failed");
                match commands.try_recv() {
                    Ok(Command::Stop) => break,
                    Ok(Command::Fail) => bail!("injected queue {queue} worker failure"),
                    Ok(command @ (Command::Pause | Command::Resume | Command::Snapshot)) => {
                        match command {
                            Command::Pause => paused.set(true),
                            Command::Resume => paused.set(false),
                            _ => {}
                        }
                        events.try_send(Event::Report(snapshot(queue, handle, paused.get(), tcp)))?;
                    }
                    Ok(Command::Prepare { .. } | Command::Finish) => bail!("raw transfer command is invalid for TCP queue {queue}"),
                    Ok(Command::Release) => bail!("queue {queue}: release before TCP drain"),
                    Err(TryRecvError::Disconnected) => bail!("queue {queue} controller disconnected"),
                    Err(TryRecvError::Empty) => {}
                }
            }
            result = listener.accept() => {
                let stream = result?;
                let peer = stream.peer_addr()?;
                ensure!(*peer.ip() == CLIENT, "queue {queue}: unexpected peer {peer}");
                ensure!(tcp.accepted < tcp.flows.len(), "queue {queue}: flow evidence capacity exceeded");
                ensure!(!tcp.flows.iter().flatten().any(|flow| flow.peer == peer),
                    "queue {queue}: duplicate TCP tuple {peer}");
                tcp.flows[tcp.accepted] = Some(TcpFlowReport { peer, bytes: 0 });
                tcp.accepted += 1;
                tasks.spawn_local(echo(stream));
            }
            result = tasks.join_next(), if !tasks.is_empty() => {
                record(&mut tcp, result.context("missing TCP task")?.context("TCP task panicked")??)?;
            }
        }
    }
    paused.set(false);
    drop(listener);
    timeout(CONTROL_TIMEOUT, async {
        while let Some(result) = tasks.join_next().await {
            record(&mut tcp, result.context("TCP task panicked")??)?;
        }
        while handle.socket_count() != 0 {
            tokio::task::yield_now().await;
        }
        Result::<()>::Ok(())
    })
    .await
    .context("TCP graceful shutdown deadline")??;
    ensure!(
        tcp.accepted == tcp.closed,
        "queue {queue}: connection task leak"
    );
    handle.shutdown();
    Ok(snapshot(queue, handle, false, tcp))
}

fn record(tcp: &mut TcpReport, result: TcpFlowReport) -> Result<()> {
    let flow = tcp
        .flows
        .iter_mut()
        .flatten()
        .find(|flow| flow.peer == result.peer)
        .context("completed TCP flow was not accepted by this worker")?;
    *flow = result;
    tcp.bytes += result.bytes;
    tcp.closed += 1;
    Ok(())
}

async fn echo(mut stream: TcpStream) -> Result<TcpFlowReport> {
    let peer = stream.peer_addr()?;
    let mut bytes = 0;
    let mut buffer = [0; 4096];
    loop {
        let length = stream.read(&mut buffer).await?;
        if length == 0 {
            stream.close().await?;
            break;
        }
        stream.write_all(&buffer[..length]).await?;
        bytes += length;
    }
    Ok(TcpFlowReport { peer, bytes })
}
