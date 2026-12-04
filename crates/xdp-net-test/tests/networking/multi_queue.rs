use std::{
    io::{Read, Write},
    net::Shutdown,
    sync::Barrier,
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use smoltcp::wire::{
    ArpOperation, ArpPacket, ArpRepr, EthernetAddress, EthernetFrame, EthernetProtocol, Ipv4Address,
};
use xdp_net::{PacketSocket, XdpMode};
use xdp_net_test::{
    MIB,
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
        let mut workers = Workers::start_tcp(network)?;
        ensure!(
            !command("ip", &["neigh", "show", "dev", "client0"])?.contains("192.0.2.2"),
            "TCP test started with a populated neighbor cache"
        );
        // Worker 1 must resolve through a reply deliberately delivered to worker 0.
        let first = peer::connect_from(40001)?;
        let mut clients = vec![(40001, first)];
        for (port, _) in &flows {
            if *port != 40001 {
                clients.push((*port, peer::connect_from(*port)?));
            }
        }
        let zero = wait_tcp(&workers, 0, |tcp| tcp.accepted == 4)?;
        let one = wait_tcp(&workers, 1, |tcp| tcp.accepted == 4)?;
        ensure!(
            zero.thread_id != one.thread_id
                && zero.thread_id != thread::current().id()
                && one.thread_id != thread::current().id(),
            "TCP stacks do not have distinct owners"
        );
        ensure!(
            zero.arp.forwarded > 0 && one.arp.received > 0,
            "cross-queue ARP resolution was not exercised: {zero:?}; {one:?}"
        );
        let barrier = Barrier::new(clients.len());
        thread::scope(|scope| {
            let clients: Vec<_> = clients
                .into_iter()
                .map(|(port, stream)| {
                    let barrier = &barrier;
                    scope.spawn(move || {
                        let data: Vec<_> = (0..MIB)
                            .map(|offset| (offset as u8).wrapping_mul(31) ^ port as u8)
                            .collect();
                        barrier.wait();
                        peer::transfer_stream(stream, &data, 4096, false)
                    })
                })
                .collect();
            let mut errors = Vec::new();
            for client in clients {
                match client.join() {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => errors.push(format!("{error:#}")),
                    Err(panic) => errors.push(format!("Linux client panicked: {panic:?}")),
                }
            }
            ensure!(
                errors.is_empty(),
                "multi-queue clients failed: {}",
                errors.join("; ")
            );
            Result::<()>::Ok(())
        })?;
        for queue in 0..2 {
            wait_tcp(&workers, queue, |tcp| tcp.closed == 4)?;
        }
        ensure!(
            steering.packets()?.iter().all(|count| *count > 0),
            "a TCP steering rule saw no traffic"
        );
        let reports = workers.shutdown()?;
        for report in &reports {
            let tcp = report.tcp.context("missing final TCP report")?;
            ensure!(
                tcp.accepted == 4 && tcp.closed == 4 && tcp.bytes == 4 * MIB && tcp.sockets == 0,
                "incomplete TCP worker accounting: {report:?}"
            );
            ensure!(
                tcp.heartbeat > 0 && tcp.max_timer_gap < Duration::from_millis(500),
                "TCP worker timer starved: {report:?}"
            );
            for flow in tcp.flows.iter().flatten() {
                ensure!(
                    flows.contains(&(flow.peer.port(), report.queue)) && flow.bytes == MIB,
                    "TCP tuple changed owner or transferred wrong bytes: {flow:?}"
                );
            }
        }
        ensure!(
            reports[0].arp.forwarded == reports[1].arp.received
                && reports[1].arp.forwarded == 0
                && reports[0].arp.received == 0
                && reports
                    .iter()
                    .all(|report| report.arp.unexpected_queue == 0),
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
        let mut workers = Workers::start_tcp(network)?;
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
        let mut workers = Workers::start_tcp(network)?;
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
        let started = Instant::now();
        loop {
            if workers.check().is_err() {
                break;
            }
            ensure!(
                started.elapsed() < Duration::from_secs(3),
                "unexpected-queue ARP did not fail the worker group"
            );
            thread::yield_now();
        }
        let error = workers
            .shutdown()
            .err()
            .context("unexpected-queue ARP reported success")?;
        ensure!(
            format!("{error:#}").contains("network ARP on queue 1: expected queue 0"),
            "unexpected-queue ARP cause was lost: {error:#}"
        );
        ensure!(
            workers.shutdown().is_err(),
            "ARP contract failure was forgotten"
        );
        ensure!(
            support::tcp_program_id(network)?.is_none(),
            "ARP contract failure left XDP attached"
        );
        Ok(())
    })
}

#[test]
fn tcp_worker_startup_rollback() -> Result<()> {
    for queue in 0..2 {
        multi_queue_tcp_topology(|network| {
            let error = Workers::start_tcp_failing(network, queue)
                .err()
                .context("TCP startup failure not injected")?;
            ensure!(
                format!("{error:#}")
                    .contains(&format!("injected queue {queue} TCP startup failure")),
                "wrong TCP startup failure: {error:#}"
            );
            ensure!(
                support::tcp_program_id(network)?.is_none(),
                "failed TCP startup left XDP attached"
            );
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn tcp_worker_failure_cleanup() -> Result<()> {
    for queue in 0..2 {
        multi_queue_tcp_topology(|network| {
            let mut workers = Workers::start_tcp(network)?;
            ensure!(
                workers.fail(queue).is_err(),
                "TCP worker failure not surfaced"
            );
            let error = workers
                .shutdown()
                .err()
                .context("failed TCP group reported success")?;
            ensure!(
                format!("{error:#}").contains(&format!("injected queue {queue} worker failure")),
                "TCP worker cause lost: {error:#}"
            );
            ensure!(
                workers.shutdown().is_err(),
                "TCP worker failure was forgotten"
            );
            ensure!(
                support::tcp_program_id(network)?.is_none(),
                "failed TCP group left XDP attached"
            );
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn tcp_worker_panic_cleanup() -> Result<()> {
    multi_queue_tcp_topology(|network| {
        let mut ready = false;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _workers = Workers::start_tcp(network).expect("start TCP cleanup workers");
            ready = true;
            panic!("deliberate TCP cleanup probe");
        }));
        ensure!(
            ready && result.is_err(),
            "TCP cleanup probe failed before readiness"
        );
        ensure!(
            support::tcp_program_id(network)?.is_none(),
            "TCP panic left XDP attached"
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

#[test]
fn worker_startup_rollback() -> Result<()> {
    // Kernel XSK pool release is deferred; immediate same-interface rebind is not a barrier.
    for queue in 0..2 {
        multi_queue_topology(|network| {
            let error = Workers::start_failing(network, queue)
                .err()
                .context("startup failure was not injected")?;
            ensure!(
                format!("{error:#}").contains(&format!("injected queue {queue} startup failure")),
                "startup failed for the wrong reason: {error:#}"
            );
            ensure!(
                support::program_id()?.is_none(),
                "failed startup left XDP attached"
            );
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn worker_failure_cleanup() -> Result<()> {
    multi_queue_topology(|network| {
        let mut workers = Workers::start(network)?;
        ensure!(workers.fail(1).is_err(), "worker failure was not surfaced");
        let error = workers
            .shutdown()
            .err()
            .context("failed worker reported successful shutdown")?;
        ensure!(
            format!("{error:#}").contains("injected queue 1 worker failure"),
            "worker cause was lost: {error:#}"
        );
        ensure!(
            workers.shutdown().is_err(),
            "observed worker failure was forgotten"
        );
        ensure!(
            support::program_id()?.is_none(),
            "failed workers left XDP attached"
        );
        Ok(())
    })
}

#[test]
fn worker_panic_cleanup() -> Result<()> {
    multi_queue_topology(|network| {
        let peer = support::sender()?;
        let mut exercised = false;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut workers = Workers::start(network).expect("start cleanup workers");
            transfer(&peer, &mut workers, 0, 0, 32).expect("exercise cleanup worker traffic");
            exercised = true;
            panic!("deliberate worker cleanup probe");
        }));
        ensure!(
            exercised && result.is_err(),
            "cleanup probe did not reach its deliberate panic"
        );
        ensure!(
            support::program_id()?.is_none(),
            "panic left worker XDP attached"
        );
        Ok(())
    })
}
