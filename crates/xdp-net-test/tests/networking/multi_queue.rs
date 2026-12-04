use std::{
    io::{Read, Write},
    net::Shutdown,
    sync::{Barrier, mpsc},
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use futures_util::io::{AsyncReadExt, AsyncWriteExt};
use smoltcp::wire::{
    ArpOperation, ArpPacket, ArpRepr, EthernetAddress, EthernetFrame, EthernetProtocol,
    Ipv4Address, Ipv4Cidr,
};
use tokio::task::JoinSet;
use xdp_net::{
    PacketSocket, XdpApp, XdpMode,
    tcp::{TcpListener, TcpOptions},
};
use xdp_net_test::{
    CLIENT, MIB, SERVER,
    capture::RawSocket,
    command,
    multi_queue::{self as support, PeerTraffic, TcpReport, TcpSteering, WorkerReport, Workers},
    multi_queue_tcp_topology, multi_queue_topology, peer,
};

fn drive(peer: &RawSocket, workers: &mut Workers, traffic: &mut PeerTraffic) -> Result<()> {
    let started = Instant::now();
    while !traffic.finished() {
        workers.check()?;
        ensure!(
            started.elapsed() < Duration::from_secs(10),
            "worker peer transfer deadline"
        );
        traffic.send(peer)?;
        traffic.receive(peer)?;
        thread::yield_now();
    }
    Ok(())
}

fn transfer(
    peer: &RawSocket,
    workers: &mut Workers,
    queue: usize,
    phase: u8,
    count: usize,
) -> Result<WorkerReport> {
    workers.prepare(queue, queue as u8, phase, count)?;
    support::steer(queue)?;
    let mut traffic = PeerTraffic::new(queue as u8, phase, count)?;
    drive(peer, workers, &mut traffic)?;
    let report = workers.finish(queue)?;
    ensure!(report.queue == queue, "wrong worker completed the transfer");
    Ok(report)
}

fn wait_tcp(
    workers: &Workers,
    queue: usize,
    ready: impl Fn(&TcpReport) -> bool,
) -> Result<WorkerReport> {
    let started = Instant::now();
    loop {
        let report = workers.snapshot(queue)?;
        let tcp = report.tcp.as_ref().context("missing TCP report")?;
        if ready(tcp) {
            return Ok(report);
        }
        ensure!(
            started.elapsed() < Duration::from_secs(3),
            "queue {queue} TCP progress deadline: {report:?}"
        );
        thread::yield_now();
    }
}

#[test]
fn tcp_flow_affinity() -> Result<()> {
    multi_queue_tcp_topology(|network| {
        let flows: Vec<_> = (0..8)
            .map(|index| (40000 + index, usize::from(index % 2)))
            .collect();
        let steering = TcpSteering::new(&flows)?;
        let (ready, received) = mpsc::sync_channel(2);
        let (reports, observed) = mpsc::sync_channel(2);
        network.with_app(
            XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24)).queues([0, 1]).mode(XdpMode::Native),
            |worker| {
                let (ready, reports) = (ready.clone(), reports.clone());
                async move {
                    let mut listener = TcpListener::bind(&worker.reactor, 8000, 8, TcpOptions::default())?;
                    ready.try_send(worker.queue_id)?;
                    let mut tasks = JoinSet::new();
                    let mut ports = Vec::with_capacity(4);
                    let mut closed = 0;
                    let mut timer = tokio::time::interval(Duration::from_millis(1));
                    let (mut heartbeat, mut max_gap, mut last) = (0, Duration::ZERO, Instant::now());
                    while closed < 4 {
                        tokio::select! {
                            _ = timer.tick() => {
                                max_gap = max_gap.max(last.elapsed());
                                last = Instant::now();
                                heartbeat += 1;
                            }
                            stream = listener.accept(), if ports.len() < 4 => {
                                let mut stream = stream?;
                                let peer = stream.peer_addr()?;
                                ensure!(*peer.ip() == CLIENT && (40000..40008).contains(&peer.port())
                                    && u32::from(peer.port() % 2) == worker.queue_id && !ports.contains(&peer.port()),
                                    "wrong or duplicate TCP tuple on queue {}: {peer}", worker.queue_id);
                                ports.push(peer.port());
                                tasks.spawn_local(async move {
                                    let mut bytes = 0;
                                    let mut buffer = [0; 4096];
                                    loop {
                                        let length = stream.read(&mut buffer).await?;
                                        if length == 0 { break; }
                                        stream.write_all(&buffer[..length]).await?;
                                        bytes += length;
                                    }
                                    stream.close().await?;
                                    ensure!(bytes == MIB, "incomplete flow {peer}: {bytes}");
                                    Result::<()>::Ok(())
                                });
                            }
                            result = tasks.join_next(), if !tasks.is_empty() => {
                                result.context("missing flow")?.context("echo task panicked")??;
                                closed += 1;
                            }
                        }
                    }
                    drop(listener);
                    tokio::time::timeout(Duration::from_secs(3), async {
                        while worker.reactor.socket_count() != 0 { tokio::task::yield_now().await; }
                    }).await.context("TCP sockets did not close")?;
                    let stats = worker.reactor.statistics();
                    ensure!(ports.len() == 4 && heartbeat > 0 && max_gap < Duration::from_millis(500),
                        "queue {} incomplete flow/timer progress", worker.queue_id);
                    ensure!(stats.frames.rx_ready == 0 && stats.frames.rx_borrowed == 0,
                        "queue {} retained received frames: {:?}", worker.queue_id, stats.frames);
                    reports.try_send((worker.queue_id, thread::current().id(), stats.arp))?;
                    Ok(())
                }
            },
            |_| {
                let first = received.recv_timeout(Duration::from_secs(3))?;
                let second = received.recv_timeout(Duration::from_secs(3))?;
                ensure!(first != second, "duplicate listener readiness");
                ensure!(!command("ip", &["neigh", "show", "dev", "client0"])?.contains("192.0.2.2"),
                    "TCP test started with a populated neighbor cache");
                // Queue one must resolve through a reply delivered to queue zero.
                let mut clients = vec![(40001, peer::connect_from(40001)?)];
                for (port, _) in &flows {
                    if *port != 40001 { clients.push((*port, peer::connect_from(*port)?)); }
                }
                let barrier = Barrier::new(clients.len());
                thread::scope(|scope| {
                    let clients: Vec<_> = clients.into_iter().map(|(port, stream)| {
                        let barrier = &barrier;
                        scope.spawn(move || {
                            let data: Vec<_> = (0..MIB)
                                .map(|offset| (offset as u8).wrapping_mul(31) ^ port as u8).collect();
                            barrier.wait();
                            peer::transfer_stream(stream, &data, 4096, false)
                        })
                    }).collect();
                    let mut errors = Vec::new();
                    for client in clients {
                        match client.join() {
                            Ok(Ok(())) => {}
                            Ok(Err(error)) => errors.push(format!("{error:#}")),
                            Err(panic) => errors.push(format!("Linux client panicked: {panic:?}")),
                        }
                    }
                    ensure!(errors.is_empty(), "multi-queue clients failed: {}", errors.join("; "));
                    Result::<()>::Ok(())
                })
            },
        )?;
        ensure!(
            steering.packets()?.iter().all(|count| *count > 0),
            "a TCP steering rule saw no traffic"
        );
        let mut reports = [
            observed.recv_timeout(Duration::from_secs(3))?,
            observed.recv_timeout(Duration::from_secs(3))?,
        ];
        reports.sort_by_key(|report| report.0);
        ensure!(
            reports[0].0 == 0
                && reports[1].0 == 1
                && reports[0].1 != reports[1].1
                && reports
                    .iter()
                    .all(|report| report.1 != thread::current().id()),
            "TCP stacks do not have distinct owners"
        );
        ensure!(
            reports[0].2.forwarded > 0
                && reports[0].2.forwarded == reports[1].2.received
                && reports[1].2.forwarded == 0
                && reports[0].2.received == 0
                && reports.iter().all(|report| report.2.unexpected_queue == 0),
            "ARP producer/consumer accounting mismatch: {reports:?}"
        );
        network.capture().wait(|stats| {
            stats.arp_requests > 0 && stats.arp_replies > 0 && stats.tcp_packets > 0
        })?;
        ensure!(
            support::tcp_program_id(network)?.is_none(),
            "TCP workers left XDP attached"
        );
        Ok(())
    })
}

#[test]
fn tcp_paused_worker_isolation() -> Result<()> {
    multi_queue_tcp_topology(|network| {
        let steering = TcpSteering::new(&[(41000, 0), (41001, 1)])?;
        let mut workers = Workers::start_tcp_pause(network)?;
        let mut waiting = peer::connect_from(41000)?;
        let active = peer::connect_from(41001)?;
        wait_tcp(&workers, 0, |tcp| tcp.accepted == 1)?;
        let before = wait_tcp(&workers, 1, |tcp| tcp.accepted == 1)?;
        let paused = workers.pause(0)?;
        let packets = steering.packets()?[0];
        waiting.write_all(b"paused")?;
        let started = Instant::now();
        while steering.packets()?[0] == packets {
            ensure!(
                started.elapsed() < Duration::from_secs(3),
                "paused queue received no peer traffic"
            );
        }
        peer::transfer_stream(active, &vec![73; MIB], 4096, false)?;
        let progress = wait_tcp(&workers, 1, |tcp| tcp.closed == 1)?;
        ensure!(
            progress.rounds > before.rounds
                && progress.tcp.context("missing TCP report")?.heartbeat
                    > before.tcp.context("missing TCP report")?.heartbeat,
            "active queue or its timer stalled behind paused worker"
        );
        let still_paused = workers.snapshot(0)?;
        ensure!(
            still_paused.paused
                && still_paused.rounds == paused.rounds
                && still_paused.counters.rx_received == paused.counters.rx_received,
            "paused TCP worker advanced its queue"
        );
        workers.resume(0)?;
        let mut echo = [0; 6];
        waiting.read_exact(&mut echo)?;
        ensure!(
            &echo == b"paused",
            "queued TCP payload corrupted after resume"
        );
        waiting.shutdown(Shutdown::Write)?;
        ensure!(waiting.read(&mut echo)? == 0, "missing TCP EOF");
        wait_tcp(&workers, 0, |tcp| tcp.closed == 1)?;
        let reports = workers.shutdown()?;
        ensure!(
            reports[0].tcp.context("missing TCP report")?.bytes == 6
                && reports[1].tcp.context("missing TCP report")?.bytes == MIB,
            "isolated TCP byte accounting mismatch"
        );
        ensure!(
            support::tcp_program_id(network)?.is_none(),
            "TCP workers left XDP attached"
        );
        Ok(())
    })
}

#[test]
fn tcp_unexpected_arp_queue() -> Result<()> {
    multi_queue_tcp_topology(|network| {
        let _steering = TcpSteering::new(&[(42000, 0)])?;
        let (ready, received) = mpsc::sync_channel(2);
        let error = network
            .with_app(
                XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24))
                    .queues([0, 1])
                    .mode(XdpMode::Native),
                |worker| {
                    let ready = ready.clone();
                    async move {
                        ready.try_send(worker.queue_id)?;
                        std::future::pending::<()>().await;
                        Ok(())
                    }
                },
                |_| {
                    let first = received.recv_timeout(Duration::from_secs(3))?;
                    let second = received.recv_timeout(Duration::from_secs(3))?;
                    ensure!(first != second, "duplicate worker readiness");
                    command(
                        "tc",
                        &[
                            "filter", "delete", "dev", "client0", "parent", "1:", "pref", "1",
                        ],
                    )?;
                    command(
                        "tc",
                        &[
                            "filter",
                            "add",
                            "dev",
                            "client0",
                            "parent",
                            "1:",
                            "protocol",
                            "arp",
                            "pref",
                            "1",
                            "matchall",
                            "action",
                            "skbedit",
                            "queue_mapping",
                            "1",
                        ],
                    )?;
                    let peer = RawSocket::packet()?;
                    let mut bytes = [0; 60];
                    let mut frame = EthernetFrame::new_unchecked(&mut bytes[..]);
                    frame.set_dst_addr(EthernetAddress::BROADCAST);
                    frame.set_src_addr(EthernetAddress([2, 0, 0, 0, 0, 1]));
                    frame.set_ethertype(EthernetProtocol::Arp);
                    ArpRepr::EthernetIpv4 {
                        operation: ArpOperation::Request,
                        source_hardware_addr: frame.src_addr(),
                        source_protocol_addr: Ipv4Address::new(192, 0, 2, 1),
                        target_hardware_addr: EthernetAddress([0; 6]),
                        target_protocol_addr: Ipv4Address::new(192, 0, 2, 2),
                    }
                    .emit(&mut ArpPacket::new_unchecked(frame.payload_mut()));
                    peer.send(&bytes)?;
                    Ok(())
                },
            )
            .err()
            .context("unexpected-queue ARP reported success")?;
        ensure!(
            format!("{error:#}").contains("network ARP on queue 1: expected queue 0"),
            "unexpected-queue ARP cause was lost: {error:#}"
        );
        ensure!(
            support::tcp_program_id(network)?.is_none(),
            "ARP contract failure left XDP attached"
        );
        Ok(())
    })
}

#[test]
fn ingress_queues() -> Result<()> {
    multi_queue_topology(|_| {
        let peer = support::sender()?;
        ensure!(
            support::program_id()?.is_none(),
            "unexpected initial XDP attachment"
        );
        let mut sockets = [None, None];
        sockets[0] = Some(PacketSocket::open_on_queue("xdp-rx", 0, XdpMode::Native)?);
        let program = support::program_id()?;
        ensure!(program.is_some(), "native XDP program missing");
        sockets[1] = Some(PacketSocket::open_on_queue("xdp-rx", 1, XdpMode::Native)?);
        ensure!(
            support::program_id()? == program,
            "second socket replaced the program"
        );
        for phase in 0..2u8 {
            for tag in 0..2u8 {
                let queue = usize::from(tag ^ phase);
                support::steer(queue)?;
                support::probe(
                    &peer,
                    &mut sockets,
                    queue,
                    tag,
                    phase,
                    if phase == 0 { 10_000 } else { 32 },
                )?;
            }
        }
        drop(sockets);
        ensure!(
            support::program_id()?.is_none(),
            "last socket left XDP attached"
        );
        Ok(())
    })
}

#[test]
fn socket_lifecycle() -> Result<()> {
    multi_queue_topology(|_| {
        let peer = support::sender()?;
        for first in 0..2 {
            let other = first ^ 1;
            let mut sockets = [None, None];
            sockets[first] = Some(PacketSocket::open_on_queue(
                "xdp-rx",
                first as u32,
                XdpMode::Native,
            )?);
            let program = support::program_id()?;
            sockets[other] = Some(PacketSocket::open_on_queue(
                "xdp-rx",
                other as u32,
                XdpMode::Native,
            )?);
            ensure!(support::program_id()? == program, "program was not reused");
            ensure!(
                PacketSocket::open_on_queue("xdp-rx", 2, XdpMode::Native).is_err(),
                "nonexistent queue was accepted"
            );
            ensure!(
                PacketSocket::open_on_queue("xdp-rx", first as u32, XdpMode::Native).is_err(),
                "duplicate queue was accepted"
            );
            ensure!(
                PacketSocket::open_on_queue("xdp-rx", first as u32, XdpMode::Generic).is_err(),
                "requested generic mode silently reused native XDP"
            );
            drop(sockets[first].take());
            ensure!(
                support::program_id()? == program,
                "closing the first socket detached the program"
            );
            support::steer(other)?;
            support::probe(&peer, &mut sockets, other, 0, first as u8, 32)?;
            sockets[first] = Some(PacketSocket::open_on_queue(
                "xdp-rx",
                first as u32,
                XdpMode::Native,
            )?);
            ensure!(
                support::program_id()? == program,
                "reopening a queue replaced the program"
            );
            drop(sockets[other].take());
            support::steer(first)?;
            support::probe(&peer, &mut sockets, first, 1, first as u8, 32)?;
            drop(sockets);
            ensure!(
                support::program_id()?.is_none(),
                "last socket left XDP attached"
            );
        }

        Ok(())
    })
}

#[test]
fn worker_threads() -> Result<()> {
    multi_queue_topology(|network| {
        let peer = support::sender()?;
        let mut workers = Workers::start(network)?;
        let program = support::program_id()?;
        let zero = workers.snapshot(0)?;
        let one = workers.snapshot(1)?;
        ensure!(
            zero.thread_id != one.thread_id
                && zero.thread_id != thread::current().id()
                && one.thread_id != thread::current().id(),
            "queues are not owned by separate worker threads"
        );
        for queue in 0..2 {
            let report = transfer(&peer, &mut workers, queue, 0, 10_000)?;
            ensure!(
                report.counters.rx_received == 10_000 && report.counters.tx_completed == 10_000,
                "incomplete worker traffic: {report:?}"
            );
        }
        let stopped = workers.stop(0)?;
        ensure!(
            stopped.frames.tx_free == xdp_net::POOL_SIZE,
            "worker 0 retained TX frames"
        );
        ensure!(
            support::program_id()? == program,
            "worker 0 detached worker 1's program"
        );
        transfer(&peer, &mut workers, 1, 1, 32)?;
        let reports = workers.shutdown()?;
        ensure!(reports.len() == 2, "missing final worker reports");
        ensure!(
            reports[0].counters.tx_completed == 10_000
                && reports[1].counters.tx_completed == 10_032,
            "final worker accounting mismatch: {reports:?}"
        );
        ensure!(
            support::program_id()?.is_none(),
            "workers left XDP attached"
        );
        Ok(())
    })
}

#[test]
fn paused_worker_isolation() -> Result<()> {
    multi_queue_topology(|network| {
        let peer = support::sender()?;
        let mut workers = Workers::start(network)?;
        workers.prepare(0, 0, 0, 8)?;
        let paused = workers.pause(0)?;
        ensure!(paused.paused, "pause was not acknowledged");
        support::steer(0)?;
        let mut waiting = PeerTraffic::new(0, 0, 8)?;
        ensure!(
            waiting.send(&peer)? == 8,
            "paused queue traffic was not submitted"
        );

        let before = workers.snapshot(1)?;
        let active = transfer(&peer, &mut workers, 1, 0, 10_000)?;
        ensure!(
            active.rounds > before.rounds && active.counters.tx_completed == 10_000,
            "active worker stalled behind paused worker: {active:?}"
        );
        let still_paused = workers.snapshot(0)?;
        ensure!(
            still_paused.paused
                && still_paused.rounds == paused.rounds
                && still_paused.counters.rx_received == paused.counters.rx_received,
            "paused worker consumed queued RX: {still_paused:?}"
        );
        ensure!(!workers.resume(0)?.paused, "resume was not acknowledged");
        drive(&peer, &mut workers, &mut waiting)?;
        let recovered = workers.finish(0)?;
        ensure!(
            recovered.counters.rx_received == 8 && recovered.counters.tx_completed == 8,
            "paused queue failed to recover: {recovered:?}"
        );
        workers.shutdown()?;
        ensure!(
            support::program_id()?.is_none(),
            "workers left XDP attached"
        );
        Ok(())
    })
}
