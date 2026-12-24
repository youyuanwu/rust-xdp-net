use std::{
    future::{Future, poll_fn},
    io::{self, Read, Write},
    net::{Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket as LinuxUdpSocket},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    task::Poll,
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
    ArpQueue, WorkerContext, XdpApp, XdpMode,
    arp::ARP_INBOX_CAPACITY,
    runtime::ReactorStats,
    tcp::{TcpListener, TcpOptions},
    udp::{UdpOptions, UdpSocket},
};
use xdp_net_test::{
    CLIENT, MIB, SERVER,
    capture::RawSocket,
    command,
    multi_queue::{self as support, TcpSteering, UdpSteering},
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

#[derive(Clone, Copy)]
enum DisconnectTransport {
    Tcp,
    Udp,
}

#[derive(Debug)]
enum DisconnectEvent {
    Ready(u32),
    Pending(u32, ReactorStats),
    Detached,
    Failed(u32, io::Error, ReactorStats),
}

struct DisconnectCallbackGuard {
    queue: u32,
    dropped: Arc<AtomicUsize>,
}

impl Drop for DisconnectCallbackGuard {
    fn drop(&mut self) {
        self.dropped.fetch_or(1 << self.queue, Ordering::SeqCst);
    }
}

async fn pending_disconnect_io(
    worker: &WorkerContext,
    detached_queue: u32,
    mut detach: watch::Receiver<bool>,
    events: &mpsc::SyncSender<DisconnectEvent>,
    io: impl Future<Output = io::Result<usize>>,
) -> Result<()> {
    let mut io = std::pin::pin!(io);
    let mut reported = false;
    let pending = poll_fn(|cx| {
        let result = io.as_mut().poll(cx);
        if result.is_pending() && !reported {
            if let Err(error) = events.try_send(DisconnectEvent::Pending(
                worker.queue_id,
                worker.reactor.statistics(),
            )) {
                return Poll::Ready(Err(io::Error::other(error)));
            }
            reported = true;
        }
        result
    });
    let mut pending = std::pin::pin!(pending);
    loop {
        tokio::select! {
            result = &mut pending => {
                let error = result.err().context("pending socket unexpectedly received data/EOF")?;
                let message = error.to_string();
                events.try_send(DisconnectEvent::Failed(
                    worker.queue_id, error, worker.reactor.statistics(),
                ))?;
                bail!("pending socket I/O failed: {message}");
            }
            changed = detach.changed(), if worker.queue_id == detached_queue => {
                changed.context("ARP disconnection controller disconnected")?;
                ensure!(*detach.borrow_and_update(), "unexpected ARP disconnection command");
                let before = worker.reactor.statistics().rounds;
                worker.reactor.disconnect_arp_endpoint()?;
                if detached_queue != 0 {
                    while worker.reactor.statistics().rounds == before {
                        tokio::task::yield_now().await;
                    }
                    events.try_send(DisconnectEvent::Detached)?;
                }
            }
        }
    }
}

async fn disconnect_worker(
    worker: WorkerContext,
    transport: DisconnectTransport,
    detached_queue: u32,
    detach: watch::Receiver<bool>,
    events: mpsc::SyncSender<DisconnectEvent>,
    dropped: Arc<AtomicUsize>,
) -> Result<()> {
    let _guard = DisconnectCallbackGuard {
        queue: worker.queue_id,
        dropped,
    };
    let mut buffer = [0; 4096];
    match transport {
        DisconnectTransport::Tcp => {
            let mut listener = TcpListener::bind(&worker.reactor, 8000, 1, TcpOptions::default())?;
            events.try_send(DisconnectEvent::Ready(worker.queue_id))?;
            let mut stream = listener.accept().await?;
            drop(listener);
            for _ in 0..16 {
                stream.read_exact(&mut buffer).await?;
                ensure!(
                    buffer.iter().all(|byte| *byte == worker.queue_id as u8),
                    "TCP flow reached the wrong ARP worker"
                );
                stream.write_all(&buffer).await?;
            }
            pending_disconnect_io(
                &worker,
                detached_queue,
                detach,
                &events,
                stream.read(&mut buffer),
            )
            .await
        }
        DisconnectTransport::Udp => {
            let mut socket = UdpSocket::bind_server(&worker.reactor, 9000, UdpOptions::default())?;
            events.try_send(DisconnectEvent::Ready(worker.queue_id))?;
            for _ in 0..16 {
                let (length, metadata) = socket.recv_from(&mut buffer).await?;
                ensure!(
                    length == 1024
                        && buffer[..length]
                            .iter()
                            .all(|byte| *byte == worker.queue_id as u8)
                        && metadata.endpoint.addr == CLIENT.into()
                        && metadata.endpoint.port == 45000 + worker.queue_id as u16
                        && metadata.local_address == Some(SERVER.into()),
                    "UDP flow reached the wrong ARP worker: {metadata:?}"
                );
                socket
                    .send_to(
                        &buffer[..length],
                        SocketAddrV4::new(CLIENT, metadata.endpoint.port),
                    )
                    .await?;
            }
            pending_disconnect_io(&worker, detached_queue, detach, &events, async {
                socket
                    .recv_from(&mut buffer)
                    .await
                    .map(|(length, _)| length)
            })
            .await
        }
    }
}

fn arp_disconnect_with_live_traffic(
    transport: DisconnectTransport,
    detached_queue: u32,
) -> Result<()> {
    multi_queue_tcp_topology(|network| {
        let flows = [(45000, 0), (45001, 1)];
        let tcp_steering = match transport {
            DisconnectTransport::Tcp => Some(TcpSteering::new(&flows)?),
            DisconnectTransport::Udp => None,
        };
        let udp_steering = match transport {
            DisconnectTransport::Udp => Some(UdpSteering::new(9000, &flows)?),
            DisconnectTransport::Tcp => None,
        };
        let (events, received) = mpsc::sync_channel(8);
        let (detach, detached) = watch::channel(false);
        let dropped = Arc::new(AtomicUsize::new(0));
        let observed = dropped.clone();
        let mut fault_time = None;
        let error = network
            .with_app(
                XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24))
                    .queues([0, 1])
                    .mode(XdpMode::Native),
                move |worker| {
                    disconnect_worker(
                        worker,
                        transport,
                        detached_queue,
                        detached.clone(),
                        events.clone(),
                        observed.clone(),
                    )
                },
                |_| {
                    let mut ready = 0;
                    for _ in 0..2 {
                        let DisconnectEvent::Ready(queue) =
                            received.recv_timeout(Duration::from_secs(3))?
                        else {
                            bail!("missing ARP disconnection worker readiness")
                        };
                        ensure!(
                            queue < 2 && ready & (1 << queue) == 0,
                            "duplicate/invalid readiness"
                        );
                        ready |= 1 << queue;
                    }
                    let mut tcp_peers = Vec::new();
                    let mut udp_peers = Vec::new();
                    for queue in 0..2 {
                        let payload = vec![
                            queue as u8;
                            match transport {
                                DisconnectTransport::Tcp => 4096,
                                DisconnectTransport::Udp => 1024,
                            }
                        ];
                        let mut echo = vec![0; payload.len()];
                        match transport {
                            DisconnectTransport::Tcp => {
                                let mut peer = peer::connect_from(45000 + queue as u16)?;
                                for _ in 0..16 {
                                    peer.write_all(&payload)?;
                                    peer.read_exact(&mut echo)?;
                                    ensure!(echo == payload, "TCP pre-disconnection echo mismatch");
                                }
                                tcp_peers.push(peer);
                            }
                            DisconnectTransport::Udp => {
                                let peer = LinuxUdpSocket::bind((CLIENT, 45000 + queue as u16))?;
                                peer.set_read_timeout(Some(Duration::from_secs(3)))?;
                                peer.set_write_timeout(Some(Duration::from_secs(3)))?;
                                for _ in 0..16 {
                                    ensure!(
                                        peer.send_to(&payload, (SERVER, 9000))? == payload.len(),
                                        "partial UDP pre-disconnection send"
                                    );
                                    let (length, source) = peer.recv_from(&mut echo)?;
                                    ensure!(
                                        length == payload.len()
                                            && echo == payload
                                            && source == SocketAddr::from((SERVER, 9000)),
                                        "UDP pre-disconnection echo mismatch"
                                    );
                                }
                                udp_peers.push(peer);
                            }
                        }
                    }
                    let mut pending = 0;
                    for _ in 0..2 {
                        let DisconnectEvent::Pending(queue, stats) =
                            received.recv_timeout(Duration::from_secs(3))?
                        else {
                            bail!("socket did not reach pending I/O before disconnection")
                        };
                        ensure!(
                            queue < 2 && pending & (1 << queue) == 0,
                            "duplicate/invalid pending I/O"
                        );
                        ensure!(
                            stats.rounds > 0
                                && stats.counters.tx_queued > 0
                                && stats.arp.disconnected == 0
                                && stats.arp.overflow == 0,
                            "invalid live pre-disconnection state: {stats:?}"
                        );
                        pending |= 1 << queue;
                    }
                    fault_time = Some(Instant::now());
                    detach.send(true)?;
                    if detached_queue != 0 {
                        ensure!(
                            matches!(
                                received.recv_timeout(Duration::from_secs(3))?,
                                DisconnectEvent::Detached
                            ),
                            "consumer endpoint was not detached"
                        );
                        RawSocket::packet()?.send(&arp_packet(ArpOperation::Reply, CLIENT))?;
                    }
                    let DisconnectEvent::Failed(queue, error, stats) =
                        received.recv_timeout(Duration::from_secs(3))?
                    else {
                        bail!("pending I/O did not wake after ARP disconnection")
                    };
                    let cause = if detached_queue == 0 {
                        "ARP queue 1: queue 0 disconnected"
                    } else {
                        "ARP queue 0 -> queue 1: disconnected"
                    };
                    ensure!(
                        queue == 1 - detached_queue
                            && error.kind() == io::ErrorKind::BrokenPipe
                            && error.to_string().contains(cause)
                            && stats.arp.disconnected == 1
                            && stats.arp.overflow == 0
                            && stats.arp.unexpected_queue == 0,
                        "wrong disconnection I/O error or accounting: {error}; {stats:?}"
                    );
                    Ok(())
                },
            )
            .err()
            .context("ARP disconnection reported application success")?;
        ensure!(
            fault_time.context("fault was not injected")?.elapsed() < Duration::from_secs(3),
            "ARP disconnection group shutdown exceeded three seconds"
        );
        let message = format!("{error:#}");
        let cause = if detached_queue == 0 {
            "ARP queue 1: queue 0 disconnected"
        } else {
            "ARP queue 0 -> queue 1: disconnected"
        };
        ensure!(
            message.contains(cause)
                && !message.contains("peer also failed")
                && !message.contains("worker cleanup"),
            "ARP disconnection cause or cleanup failed: {message}"
        );
        ensure!(
            dropped.load(Ordering::SeqCst) == 3,
            "ARP disconnection retained a worker callback"
        );
        let packets = if let Some(steering) = &tcp_steering {
            steering.packets()?
        } else {
            udp_steering
                .as_ref()
                .context("missing UDP steering")?
                .packets()?
        };
        ensure!(
            packets.iter().all(|count| *count >= 16),
            "missing live traffic on a queue: {packets:?}"
        );
        ensure!(
            support::tcp_program_id(network)?.is_none(),
            "ARP disconnection left XDP attached"
        );
        Ok(())
    })
}

#[test]
fn tcp_arp_producer_disconnect_wakes_pending_io() -> Result<()> {
    arp_disconnect_with_live_traffic(DisconnectTransport::Tcp, 0)
}

#[test]
fn tcp_arp_consumer_disconnect_wakes_pending_io() -> Result<()> {
    arp_disconnect_with_live_traffic(DisconnectTransport::Tcp, 1)
}

#[test]
fn udp_arp_producer_disconnect_wakes_pending_io() -> Result<()> {
    arp_disconnect_with_live_traffic(DisconnectTransport::Udp, 0)
}

#[test]
fn udp_arp_consumer_disconnect_wakes_pending_io() -> Result<()> {
    arp_disconnect_with_live_traffic(DisconnectTransport::Udp, 1)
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

fn steer_arp_to_one() -> Result<()> {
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
    Ok(())
}

#[test]
fn last_arp_queue_delivers_to_zero() -> Result<()> {
    multi_queue_tcp_topology(|network| {
        let _steering = TcpSteering::new(&[(42000, 0)])?;
        steer_arp_to_one()?;
        let (ready, received) = mpsc::sync_channel(2);
        network.with_app(
            XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24))
                .queues([1, 0])
                .arp_queue(ArpQueue::Last)
                .mode(XdpMode::Native),
            |worker| {
                let ready = ready.clone();
                async move {
                    ready.try_send(worker.queue_id)?;
                    loop {
                        let stats = worker.reactor.statistics().arp;
                        if stats.received > 0 || stats.forwarded > 0 {
                            ensure!(
                                (worker.queue_id == 0 && stats.received > 0)
                                    || (worker.queue_id == 1 && stats.forwarded > 0),
                                "incorrect ARP producer: {stats:?}"
                            );
                            return Ok(());
                        }
                        tokio::task::yield_now().await;
                    }
                }
            },
            |_| {
                received.recv_timeout(Duration::from_secs(3))?;
                received.recv_timeout(Duration::from_secs(3))?;
                RawSocket::packet()?.send(&arp_packet(ArpOperation::Reply, CLIENT))?;
                Ok(())
            },
        )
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
                    steer_arp_to_one()?;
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
