use std::{
    io::{Read, Write},
    net::Ipv4Addr,
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use futures_util::io::{AsyncReadExt, AsyncWriteExt};
use smoltcp::wire::{
    ArpOperation, ArpPacket, ArpRepr, EthernetAddress, EthernetFrame, EthernetProtocol, Ipv4Cidr,
};
use tokio::sync::watch;
use xdp_net::{
    WorkerContext, XdpApp, XdpMode,
    arp::ARP_INBOX_CAPACITY,
    runtime::ReactorStats,
    tcp::{TcpListener, TcpOptions},
};
use xdp_net_test::{
    CLIENT, MIB, SERVER,
    capture::RawSocket,
    command,
    multi_queue::{self as support, TcpSteering},
    multi_queue_tcp_topology, peer,
};

fn arp_packet(operation: ArpOperation, source: Ipv4Addr) -> [u8; 60] {
    let mut bytes = [0; 60];
    let mut frame = EthernetFrame::new_unchecked(&mut bytes[..]);
    let destination = EthernetAddress([2, 0, 0, 0, 0, 2]);
    frame.set_dst_addr(if operation == ArpOperation::Request {
        EthernetAddress::BROADCAST
    } else {
        destination
    });
    frame.set_src_addr(EthernetAddress([2, 0, 0, 0, 0, 1]));
    frame.set_ethertype(EthernetProtocol::Arp);
    ArpRepr::EthernetIpv4 {
        operation,
        source_hardware_addr: frame.src_addr(),
        source_protocol_addr: source,
        target_hardware_addr: if operation == ArpOperation::Request {
            EthernetAddress([0; 6])
        } else {
            destination
        },
        target_protocol_addr: SERVER,
    }
    .emit(&mut ArpPacket::new_unchecked(frame.payload_mut()));
    bytes
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ArpPressurePhase {
    Idle,
    Snapshot(u32),
    Resume,
    Finish,
}

type ArpPressureEvent = (u32, ArpPressurePhase, ReactorStats);

async fn arp_pressure_worker(
    worker: WorkerContext,
    mut phases: watch::Receiver<ArpPressurePhase>,
    reports: mpsc::SyncSender<ArpPressureEvent>,
) -> Result<()> {
    let mut listener = TcpListener::bind(&worker.reactor, 8000, 1, TcpOptions::default())?;
    if worker.queue_id == 1 {
        let before = worker.reactor.statistics().rounds;
        worker.reactor.set_arp_copies_paused(true)?;
        while worker.reactor.statistics().rounds == before {
            tokio::task::yield_now().await;
        }
    }
    reports.try_send((
        worker.queue_id,
        ArpPressurePhase::Idle,
        worker.reactor.statistics(),
    ))?;
    let serving = async {
        let mut stream = listener.accept().await?;
        drop(listener);
        let mut bytes = 0;
        let mut buffer = [0; 4096];
        loop {
            let length = stream.read(&mut buffer).await?;
            if length == 0 {
                break;
            }
            stream.write_all(&buffer[..length]).await?;
            bytes += length;
        }
        stream.close().await?;
        ensure!(
            bytes == MIB,
            "ARP pressure worker received {bytes}/{MIB} bytes"
        );
        Ok::<(), anyhow::Error>(())
    };
    let mut serving = Box::pin(serving);
    let mut finished = false;
    loop {
        tokio::select! {
            result = &mut serving, if !finished => {
                result?;
                finished = true;
            }
            changed = phases.changed() => {
                changed.context("ARP pressure controller disconnected")?;
                let phase = *phases.borrow_and_update();
                match phase {
                    ArpPressurePhase::Resume if worker.queue_id == 1 => {
                        let before = worker.reactor.statistics().rounds;
                        worker.reactor.set_arp_copies_paused(false)?;
                        while worker.reactor.statistics().rounds == before {
                            tokio::task::yield_now().await;
                        }
                    }
                    ArpPressurePhase::Finish => {
                        if !finished {
                            serving.await?;
                        }
                        return Ok(());
                    }
                    ArpPressurePhase::Idle => bail!("unexpected idle ARP pressure phase"),
                    ArpPressurePhase::Snapshot(_) | ArpPressurePhase::Resume => {}
                }
                reports.try_send((worker.queue_id, phase, worker.reactor.statistics()))?;
            }
        }
    }
}

fn arp_pressure_reports(
    reports: &mpsc::Receiver<ArpPressureEvent>,
    phase: ArpPressurePhase,
) -> Result<[ReactorStats; 2]> {
    let mut observed = [None; 2];
    for _ in 0..2 {
        let (queue, reported, stats) = reports.recv_timeout(Duration::from_secs(3))?;
        ensure!(
            reported == phase,
            "unexpected ARP pressure phase {reported:?}"
        );
        let index = usize::try_from(queue)?;
        ensure!(
            index < observed.len() && observed[index].is_none(),
            "invalid or duplicate ARP pressure queue {queue}"
        );
        ensure!(
            stats.arp.disconnected == 0 && stats.arp.unexpected_queue == 0,
            "fatal ARP error during pressure: {:?}",
            stats.arp
        );
        observed[index] = Some(stats);
    }
    Ok([
        observed[0].context("missing queue zero pressure report")?,
        observed[1].context("missing queue one pressure report")?,
    ])
}

fn wait_arp_pressure(
    phases: &watch::Sender<ArpPressurePhase>,
    reports: &mpsc::Receiver<ArpPressureEvent>,
    sequence: &mut u32,
    check: impl Fn(&[ReactorStats; 2]) -> bool,
) -> Result<[ReactorStats; 2]> {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        *sequence += 1;
        let phase = ArpPressurePhase::Snapshot(*sequence);
        phases.send(phase)?;
        let stats = arp_pressure_reports(reports, phase)?;
        if check(&stats) {
            return Ok(stats);
        }
        ensure!(
            Instant::now() < deadline,
            "ARP pressure progress deadline: {stats:?}"
        );
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn tcp_arp_overflow_recovers_with_live_traffic() -> Result<()> {
    multi_queue_tcp_topology(|network| {
        let namespace = &network.namespace_names()[0];
        command(
            "ip",
            &[
                "netns",
                "exec",
                namespace,
                "sysctl",
                "-w",
                "net.ipv4.conf.client0.arp_ignore=8",
            ],
        )?;
        ensure!(
            command(
                "ip",
                &[
                    "netns",
                    "exec",
                    namespace,
                    "sysctl",
                    "-n",
                    "net.ipv4.conf.client0.arp_ignore",
                ],
            )?
            .trim()
                == "8",
            "isolated peer must leave ARP replies to the controlled raw peer"
        );
        let steering = TcpSteering::new(&[(45000, 0), (45001, 1)])?;
        let app = XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24))
            .queues([0, 1])
            .mode(XdpMode::Native);
        let (phases, phase) = watch::channel(ArpPressurePhase::Idle);
        let (reports, received) = mpsc::sync_channel(2);
        network.with_app(
            app,
            move |worker| arp_pressure_worker(worker, phase.clone(), reports.clone()),
            |_| {
                let initial = arp_pressure_reports(&received, ArpPressurePhase::Idle)?;
                let mut active = peer::connect_from(45000)?;
                let payload: Vec<_> = (0..MIB).map(|offset| offset as u8).collect();
                let mut echo = vec![0; 4096];
                active.write_all(&payload[..4096])?;
                active.read_exact(&mut echo)?;
                ensure!(echo == payload[..4096], "initial queue zero echo mismatch");
                let raw = RawSocket::packet()?;
                let irrelevant = arp_packet(ArpOperation::Reply, Ipv4Addr::new(192, 0, 2, 3));
                let mut sequence = 0;
                let baseline = wait_arp_pressure(&phases, &received, &mut sequence, |_| true)?;
                ensure!(
                    baseline[0].arp.forwarded == 0 && baseline[1].arp.received == 0,
                    "queue one must start without a queued or learned peer reply"
                );
                for sent in (4..=ARP_INBOX_CAPACITY + 4).step_by(4) {
                    for _ in 0..4 {
                        raw.send(&irrelevant)?;
                    }
                    wait_arp_pressure(&phases, &received, &mut sequence, |stats| {
                        stats[0].arp.forwarded + stats[0].arp.overflow == sent as u64
                    })?;
                }
                let full = wait_arp_pressure(&phases, &received, &mut sequence, |_| true)?;
                ensure!(
                    full[0].arp.forwarded == ARP_INBOX_CAPACITY as u64
                        && full[0].arp.overflow == 4
                        && full[1].arp.received == 0,
                    "expected a full bounded inbox and four counted drops: {full:?}"
                );
                thread::scope(|scope| {
                    let connecting = scope.spawn(|| peer::connect_from(45001));
                    network.capture().wait(|stats| {
                        stats
                            .arp_requests_by_target
                            .get(&CLIENT)
                            .copied()
                            .unwrap_or(0)
                            > 0
                    })?;
                    let required = arp_packet(ArpOperation::Reply, CLIENT);
                    raw.send(&required)?;
                    let dropped = wait_arp_pressure(&phases, &received, &mut sequence, |stats| {
                        stats[0].arp.overflow == 5
                    })?;
                    ensure!(
                        dropped[0].arp.forwarded == ARP_INBOX_CAPACITY as u64
                            && dropped[1].arp.received == 0
                            && dropped[1].rounds > initial[1].rounds
                            && !connecting.is_finished(),
                        "required reply was not dropped while queue one kept progressing"
                    );
                    active.write_all(&payload[4096..8192])?;
                    active.read_exact(&mut echo)?;
                    ensure!(
                        echo == payload[4096..8192],
                        "queue zero stalled under ARP pressure"
                    );
                    peer::transfer_stream(active, &payload[8192..], 4096, false)?;
                    phases.send(ArpPressurePhase::Resume)?;
                    let resumed = arp_pressure_reports(&received, ArpPressurePhase::Resume)?;
                    let retried = wait_arp_pressure(&phases, &received, &mut sequence, |stats| {
                        stats[1].counters.tx_queued > resumed[1].counters.tx_queued
                    })?;
                    // Until a reply arrives, queue one's only TX is neighbor discovery.
                    network.capture().wait(|stats| {
                        stats
                            .arp_requests_by_target
                            .get(&CLIENT)
                            .copied()
                            .unwrap_or(0)
                            >= retried[1].counters.tx_queued
                    })?;
                    ensure!(
                        !connecting.is_finished(),
                        "connection completed without a peer reply"
                    );
                    raw.send(&required)?;
                    let stream = connecting.join().map_err(|panic| {
                        anyhow::anyhow!("ARP pressure client panicked: {panic:?}")
                    })??;
                    peer::transfer_stream(stream, &payload, 4096, false)?;
                    let recovered =
                        wait_arp_pressure(&phases, &received, &mut sequence, |stats| {
                            stats[1].arp.received == (ARP_INBOX_CAPACITY + 1) as u64
                        })?;
                    ensure!(
                        recovered[0].arp.forwarded == (ARP_INBOX_CAPACITY + 1) as u64
                            && recovered[0].arp.overflow == 5
                            && recovered[1].arp.overflow == 0,
                        "overflow recovery accounting mismatch: {recovered:?}"
                    );
                    phases.send(ArpPressurePhase::Finish)?;
                    Ok(())
                })
            },
        )?;
        ensure!(
            steering.packets()?.iter().all(|count| *count > 0),
            "missing TCP traffic on a queue"
        );
        ensure!(
            support::tcp_program_id(network)?.is_none(),
            "ARP overflow recovery left XDP attached"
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
                    peer.send(&arp_packet(ArpOperation::Request, CLIENT))?;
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
