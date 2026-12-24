use std::{
    collections::BTreeSet,
    future::{Future, poll_fn},
    io::Read,
    net::{Ipv4Addr, SocketAddrV4, TcpListener as LinuxListener},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    task::Poll,
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use futures_util::io::{AsyncReadExt, AsyncWriteExt};
use smoltcp::wire::Ipv4Cidr;
use tokio::sync::watch;
use xdp_net::{
    PollMode, WorkerContext, XdpApp, XdpMode,
    runtime::ReactorStats,
    tcp::{RssConfig, TcpListener, TcpOptions, TcpStream},
    udp::{UdpOptions, UdpSocket},
};
use xdp_net_test::{
    CLIENT, MIB, Network, ROUTED_PEER, SERVER,
    multi_queue::{self, TcpSteering},
    multi_queue_tcp_topology, peer, routed_tcp_topology, topology,
};

const ADDRESS: Ipv4Cidr = Ipv4Cidr::new(SERVER, 24);
const RSS_KEY: [u8; 16] = [
    0x6d, 0x5a, 0x56, 0xda, 0x25, 0x5b, 0x0e, 0xc2, 0x41, 0x67, 0x25, 0x3d, 0x43, 0, 0, 0x02,
];
const RSS_TABLE: [u32; 4] = [1, 0, 0, 1];

fn reference_reply_queue(remote: Ipv4Addr, port: u16) -> u32 {
    multi_queue::reference_reply_queue(
        &RSS_KEY,
        &RSS_TABLE,
        SocketAddrV4::new(SERVER, port),
        SocketAddrV4::new(remote, 8001),
    )
    .expect("valid TCP RSS fixture")
}

async fn client_echo(stream: TcpStream) -> Result<()> {
    let payload: Vec<_> = (0..MIB)
        .map(|offset| (offset as u8).wrapping_mul(31) ^ 0xa5)
        .collect();
    let (mut reader, mut writer) = stream.split();
    let send = async {
        writer.write_all(&payload).await?;
        writer.close().await?;
        Ok::<(), anyhow::Error>(())
    };
    let receive = async {
        let mut echoed = Vec::new();
        reader.read_to_end(&mut echoed).await?;
        ensure!(echoed == payload, "runner client echo mismatch");
        Ok::<(), anyhow::Error>(())
    };
    tokio::try_join!(send, receive)?;
    Ok(())
}

#[test]
fn completed_queue_zero_application_keeps_arp_alive() -> Result<()> {
    queue_zero_arp(PollMode::Busy)
}

#[test]
fn interrupt_polling_keeps_arp_alive_after_queue_zero_callback() -> Result<()> {
    queue_zero_arp(PollMode::Interrupt)
}

fn queue_zero_arp(mode: PollMode) -> Result<()> {
    multi_queue_tcp_topology(|network| {
        let steering = TcpSteering::new(&[(47001, 1)])?;
        let app = XdpApp::new("server0", ADDRESS)
            .poll_mode(mode)
            .queues([1, 0])
            .mode(XdpMode::Native);
        let (ready, received) = mpsc::sync_channel(1);
        let (owners, observed) = mpsc::sync_channel(2);
        network.with_app(
            app,
            move |worker| {
                let (ready, owners) = (ready.clone(), owners.clone());
                async move {
                    owners.try_send((worker.queue_id, thread::current().id()))?;
                    if worker.queue_id == 0 {
                        return Ok(());
                    }
                    let mut listener =
                        TcpListener::bind(&worker.reactor, 8000, 1, TcpOptions::default())?;
                    ready.try_send(())?;
                    let mut stream = listener.accept().await?;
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
                    drop(stream);
                    drop(listener);
                    while worker.reactor.socket_count() != 0 {
                        tokio::task::yield_now().await;
                    }
                    ensure!(bytes == MIB, "incomplete callback echo: {bytes}");
                    ensure!(
                        worker.reactor.statistics().arp.received > 0,
                        "queue one did not learn through queue zero's ARP owner"
                    );
                    Ok(())
                }
            },
            |_| {
                received.recv_timeout(Duration::from_secs(3))?;
                let payload: Vec<_> = (0..MIB).map(|offset| offset as u8).collect();
                peer::transfer_stream(peer::connect_from(47001)?, &payload, 4096, false)?;
                let first = observed.recv_timeout(Duration::from_secs(3))?;
                let second = observed.recv_timeout(Duration::from_secs(3))?;
                ensure!(
                    first.0 != second.0
                        && first.1 != second.1
                        && first.1 != thread::current().id()
                        && second.1 != thread::current().id(),
                    "callbacks were not executed on distinct owning threads"
                );
                Ok(())
            },
        )?;
        ensure!(
            steering.packets()?[0] > 0,
            "queue-one TCP steering saw no traffic"
        );
        ensure!(
            multi_queue::tcp_program_id(network)?.is_none(),
            "XdpApp left XDP attached"
        );
        Ok(())
    })
}

#[test]
fn interrupt_polling_connect_and_timeout_without_tcp_ingress() -> Result<()> {
    topology(false, |network| {
        let mut impairment = peer::Impairment::new("tcp")?;
        let stats = network.run_in_server(|| {
            XdpApp::new("server0", ADDRESS)
                .descriptors(32, 16)
                .frames_per_queue(65, 33)
                .poll_mode(PollMode::Interrupt)
                .run_with_stats(|worker| async move {
                    tokio::time::sleep(Duration::from_millis(40)).await;
                    let before = worker.reactor.statistics();
                    let connect = TcpStream::connect(
                        &worker.reactor,
                        SocketAddrV4::new(CLIENT, 8001),
                        TcpOptions {
                            timeout: Some(Duration::from_millis(250)),
                            ..TcpOptions::default()
                        },
                    );
                    let result = tokio::time::timeout(Duration::from_secs(2), connect).await?;
                    ensure!(
                        matches!(result, Err(ref e) if e.kind() == std::io::ErrorKind::TimedOut),
                        "expected a stack TCP timeout"
                    );
                    let after = worker.reactor.statistics();
                    ensure!(
                        after.software_wakes > before.software_wakes,
                        "connect did not wake the idle worker"
                    );
                    ensure!(
                        after.timer_wakes > before.timer_wakes,
                        "no timer wake during connect"
                    );
                    Ok(())
                })
        })?;
        let [queue] = stats.as_slice() else {
            bail!("expected one queue snapshot")
        };
        let frames = queue.reactor.frames;
        ensure!(
            frames.tx_free == 33 && frames.rx_ready + frames.rx_refill + frames.rx_kernel == 65,
            "asymmetric pools not recovered: {queue:?}"
        );
        ensure!(
            queue.reactor.counters.tx_completed > 0
                && queue.kernel.rx_invalid_descs() == 0
                && queue.kernel.tx_invalid_descs() == 0,
            "unexpected final statistics: {queue:?}"
        );
        ensure!(impairment.stats()?.1 > 0, "no TCP replies were dropped");
        impairment.finish()
    })
}

#[test]
fn single_queue_client() -> Result<()> {
    on_link_client(None)
}

#[test]
fn gateway_keeps_on_link_client_direct() -> Result<()> {
    on_link_client(Some(Ipv4Addr::new(192, 0, 2, 3)))
}

fn on_link_client(gateway: Option<Ipv4Addr>) -> Result<()> {
    topology(false, |network| {
        let listener = LinuxListener::bind((CLIENT, 8001))?;
        let mut app = XdpApp::new("server0", ADDRESS);
        if let Some(gateway) = gateway {
            app = app.gateway(gateway);
        }
        network.with_app(
            app,
            |worker| async move {
                let stream = TcpStream::connect(
                    &worker.reactor,
                    SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 8001),
                    TcpOptions::default(),
                )
                .await?;
                client_echo(stream).await
            },
            |_| peer::serve_linux(listener, false),
        )?;
        network
            .capture()
            .wait(|stats| stats.arp_requests > 0 && stats.tcp_packets > 0)?;
        if let Some(gateway) = gateway {
            ensure!(
                !network.capture().stats()?.arp_targets.contains(&gateway),
                "on-link traffic incorrectly resolved the default gateway"
            );
        }
        Ok(())
    })
}

#[test]
fn gateway_single_queue_client_reaches_off_subnet_peer() -> Result<()> {
    routed_clients(1)
}

#[test]
fn gateway_rss_clients_on_both_workers_reach_off_subnet_peer() -> Result<()> {
    routed_clients(2)
}

fn routed_clients(queues: u32) -> Result<()> {
    routed_tcp_topology(queues, |network| {
        ensure!(
            !ADDRESS.contains_addr(&ROUTED_PEER),
            "peer must be off-subnet"
        );
        let flows: Vec<_> = (49152..49184)
            .map(|port| (port, reference_reply_queue(ROUTED_PEER, port) as usize))
            .collect();
        let mut app = XdpApp::new("server0", ADDRESS).gateway(CLIENT);
        let steering = if queues == 2 {
            app = app
                .queues([1, 0])
                .mode(XdpMode::Native)
                .tcp_active_open_rss(RssConfig::from_verified_parameters(
                    RSS_KEY.to_vec(),
                    RSS_TABLE.to_vec(),
                )?);
            Some(TcpSteering::for_active_opens_from(
                ROUTED_PEER,
                8001,
                &flows,
            )?)
        } else {
            None
        };
        network.run_in_peer(|| {
            let listener = LinuxListener::bind((ROUTED_PEER, 8001))?;
            listener.set_nonblocking(true)?;
            network.with_app(
                app,
                |worker| async move {
                    let mut stream = TcpStream::connect(
                        &worker.reactor,
                        SocketAddrV4::new(ROUTED_PEER, 8001),
                        TcpOptions::default(),
                    )
                    .await?;
                    stream.write_all(&worker.queue_id.to_be_bytes()).await?;
                    client_echo(stream).await?;
                    if worker.queue_id == 1 {
                        ensure!(
                            worker.reactor.statistics().arp.received > 0,
                            "queue one did not learn the gateway through ARP sharing"
                        );
                    }
                    Ok(())
                },
                |_| {
                    let deadline = Instant::now() + Duration::from_secs(8);
                    let mut clients = Vec::new();
                    let mut owners = BTreeSet::new();
                    while clients.len() < queues as usize {
                        match listener.accept() {
                            Ok((mut stream, address)) => {
                                ensure!(
                                    address.ip() == SERVER
                                        && stream.local_addr()?.ip() == ROUTED_PEER,
                                    "routed connection has incorrect endpoints"
                                );
                                stream.set_read_timeout(Some(Duration::from_secs(8)))?;
                                let mut header = [0; 4];
                                stream.read_exact(&mut header)?;
                                let owner = u32::from_be_bytes(header);
                                ensure!(
                                    owner < queues && owners.insert(owner),
                                    "unexpected or duplicate routed worker {owner}"
                                );
                                if queues == 2 {
                                    ensure!(
                                        owner == reference_reply_queue(ROUTED_PEER, address.port()),
                                        "routed RSS reply tuple does not belong to worker {owner}"
                                    );
                                }
                                clients.push(stream);
                            }
                            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                                ensure!(Instant::now() < deadline, "routed client accept deadline");
                                thread::sleep(Duration::from_millis(1));
                            }
                            Err(error) => return Err(error.into()),
                        }
                    }
                    thread::scope(|scope| {
                        let tasks: Vec<_> = clients
                            .into_iter()
                            .map(|stream| scope.spawn(|| peer::echo_linux_stream(stream, false)))
                            .collect();
                        for task in tasks {
                            task.join().map_err(|panic| {
                                anyhow::anyhow!("routed Linux peer panicked: {panic:?}")
                            })??;
                        }
                        Ok(())
                    })
                },
            )
        })?;
        network.capture().wait(|stats| {
            stats.arp_targets.contains(&CLIENT)
                && stats
                    .tcp_destinations
                    .contains(&(ROUTED_PEER, [2, 0, 0, 0, 0, 1]))
        })?;
        ensure!(
            !network
                .capture()
                .stats()?
                .arp_targets
                .contains(&ROUTED_PEER),
            "userspace attempted ARP for the off-subnet TCP endpoint"
        );
        if let Some(steering) = steering {
            let packets = steering.packets()?;
            for owner in [0, 1] {
                ensure!(
                    flows
                        .iter()
                        .zip(&packets)
                        .filter(|((_, queue), _)| *queue == owner)
                        .map(|(_, count)| *count)
                        .sum::<u64>()
                        > 0,
                    "queue {owner} routed reply steering saw no packets"
                );
            }
        }
        ensure!(
            multi_queue::tcp_program_id(network)?.is_none(),
            "routed client app left XDP attached"
        );
        Ok(())
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NeighborPhase {
    Idle,
    Warm(u8),
    Synchronize(u64),
    Expire(u32),
    Stop,
}

type NeighborEvent = (u32, NeighborPhase, ReactorStats);

async fn neighbor_worker(
    worker: WorkerContext,
    remote: Ipv4Addr,
    mut phases: watch::Receiver<NeighborPhase>,
    reports: mpsc::SyncSender<NeighborEvent>,
) -> Result<()> {
    let mut stream = TcpStream::connect(
        &worker.reactor,
        SocketAddrV4::new(remote, 8001),
        TcpOptions {
            timeout: None,
            ..TcpOptions::default()
        },
    )
    .await?;
    stream.write_all(&worker.queue_id.to_be_bytes()).await?;
    stream.flush().await?;
    let (mut reader, mut writer) = stream.split();
    let payload: Vec<_> = (0..MIB)
        .map(|offset| (offset as u8).wrapping_mul(31) ^ 0xa5)
        .collect();
    let mut echo = vec![0; MIB];
    let mut transferred = 0;
    loop {
        phases
            .changed()
            .await
            .context("neighbor phase controller disconnected")?;
        let phase = *phases.borrow_and_update();
        let transfer = match phase {
            NeighborPhase::Warm(_) => true,
            NeighborPhase::Expire(owner) if owner == worker.queue_id => {
                worker.reactor.advance_stack_time(Duration::from_secs(61))?;
                true
            }
            NeighborPhase::Expire(_) => continue,
            NeighborPhase::Synchronize(expected) => {
                if worker.queue_id == 1 {
                    tokio::time::timeout(Duration::from_secs(3), async {
                        while worker.reactor.statistics().arp.received < expected {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .context("queue one did not drain the gateway ARP replies")?;
                }
                false
            }
            NeighborPhase::Stop => break,
            NeighborPhase::Idle => bail!("unexpected idle neighbor phase"),
        };
        if transfer {
            let send = async {
                writer.write_all(&payload).await?;
                writer.flush().await?;
                Ok::<(), anyhow::Error>(())
            };
            let receive = async {
                reader.read_exact(&mut echo).await?;
                ensure!(
                    echo == payload,
                    "neighbor phase {phase:?} corrupted the echo"
                );
                Ok::<(), anyhow::Error>(())
            };
            tokio::try_join!(send, receive)?;
            transferred += MIB;
        }
        reports.try_send((worker.queue_id, phase, worker.reactor.statistics()))?;
    }
    ensure!(
        transferred == 3 * MIB,
        "incomplete neighbor phase transfers"
    );
    writer.close().await?;
    let mut extra = [0];
    ensure!(
        reader.read(&mut extra).await? == 0,
        "excess neighbor echo data"
    );
    Ok(())
}

fn neighbor_phase(
    phases: &watch::Sender<NeighborPhase>,
    reports: &mpsc::Receiver<NeighborEvent>,
    phase: NeighborPhase,
    owners: &[u32],
) -> Result<[Option<ReactorStats>; 2]> {
    phases.send(phase)?;
    let mut observed = [None; 2];
    for _ in owners {
        let (queue, reported, statistics) = reports.recv_timeout(Duration::from_secs(5))?;
        ensure!(
            owners.contains(&queue) && reported == phase,
            "unexpected neighbor report from queue {queue}: {reported:?}, expected {phase:?}"
        );
        let index = usize::try_from(queue)?;
        ensure!(
            index < observed.len() && observed[index].is_none(),
            "invalid or duplicate neighbor report from queue {queue}"
        );
        ensure!(
            statistics.arp.overflow == 0
                && statistics.arp.disconnected == 0
                && statistics.arp.unexpected_queue == 0,
            "neighbor phase {phase:?} failed ARP sharing: {:?}",
            statistics.arp
        );
        observed[index] = Some(statistics);
    }
    Ok(observed)
}

fn synchronize_neighbors(
    phases: &watch::Sender<NeighborPhase>,
    reports: &mpsc::Receiver<NeighborEvent>,
    mut expected: u64,
) -> Result<[ReactorStats; 2]> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let observed = neighbor_phase(
            phases,
            reports,
            NeighborPhase::Synchronize(expected),
            &[0, 1],
        )?;
        let zero = observed[0].context("missing queue zero neighbor snapshot")?;
        let one = observed[1].context("missing queue one neighbor snapshot")?;
        if zero.arp.forwarded == one.arp.received {
            return Ok([zero, one]);
        }
        ensure!(
            Instant::now() < deadline,
            "ARP fan-out synchronization deadline"
        );
        expected = zero.arp.forwarded.max(one.arp.received);
    }
}

#[test]
fn neighbor_expiry_re_resolves_on_link_peer_on_each_worker() -> Result<()> {
    multi_queue_tcp_topology(|network| neighbor_expiry(network, CLIENT))
}

#[test]
fn gateway_neighbor_expiry_re_resolves_on_each_worker() -> Result<()> {
    routed_tcp_topology(2, |network| neighbor_expiry(network, ROUTED_PEER))
}

fn neighbor_expiry(network: &Network, remote: Ipv4Addr) -> Result<()> {
    let flows: Vec<_> = (49152..49184)
        .map(|port| (port, reference_reply_queue(remote, port) as usize))
        .collect();
    let steering = TcpSteering::for_active_opens_from(remote, 8001, &flows)?;
    let mut app = XdpApp::new("server0", ADDRESS)
        .queues([0, 1])
        .mode(XdpMode::Native)
        .tcp_active_open_rss(RssConfig::from_verified_parameters(
            RSS_KEY.to_vec(),
            RSS_TABLE.to_vec(),
        )?);
    if remote == ROUTED_PEER {
        app = app.gateway(CLIENT);
    }
    let (phases, phase) = watch::channel(NeighborPhase::Idle);
    let (reports, received) = mpsc::sync_channel(2);
    let exercise = move || -> Result<()> {
        let listener = LinuxListener::bind((remote, 8001))?;
        listener.set_nonblocking(true)?;
        network.with_app(
            app,
            move |worker| neighbor_worker(worker, remote, phase.clone(), reports.clone()),
            |shutdown| {
                let deadline = Instant::now() + Duration::from_secs(8);
                let mut clients = Vec::new();
                let mut owners = BTreeSet::new();
                while clients.len() < 2 {
                    match listener.accept() {
                        Ok((mut stream, address)) => {
                            stream.set_read_timeout(Some(Duration::from_secs(8)))?;
                            let mut header = [0; 4];
                            stream.read_exact(&mut header)?;
                            let owner = u32::from_be_bytes(header);
                            ensure!(
                                address.ip() == SERVER
                                    && stream.local_addr()?.ip() == remote
                                    && owner < 2
                                    && owners.insert(owner)
                                    && owner == reference_reply_queue(remote, address.port()),
                                "incorrect neighbor flow endpoints or owner"
                            );
                            clients.push(stream);
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            ensure!(Instant::now() < deadline, "neighbor client accept deadline");
                            thread::sleep(Duration::from_millis(1));
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
                thread::scope(|scope| {
                    let tasks: Vec<_> = clients
                        .into_iter()
                        .map(|stream| {
                            scope.spawn(|| peer::echo_linux_stream_bytes(stream, false, 3 * MIB))
                        })
                        .collect();
                    let result = (|| -> Result<()> {
                        let learned =
                            neighbor_phase(&phases, &received, NeighborPhase::Warm(0), &[0, 1])?;
                        let mut snapshots = synchronize_neighbors(
                            &phases,
                            &received,
                            learned[0].context("missing initial queue zero report")?.arp.forwarded,
                        )?;
                        ensure!(
                            snapshots[0].arp.forwarded > 0 && snapshots[1].arp.received > 0,
                            "both workers must learn the initial neighbor"
                        );
                        let requests = |stats: &xdp_net_test::capture::Stats| {
                            stats.arp_requests_by_target.get(&CLIENT).copied().unwrap_or(0)
                        };
                        network.capture().wait(|stats| requests(stats) >= snapshots[0].arp.forwarded)?;
                        let mut before = requests(&network.capture().stats()?);
                        let warm =
                            neighbor_phase(&phases, &received, NeighborPhase::Warm(1), &[0, 1])?;
                        ensure!(
                            warm[0].context("missing warm queue zero report")?.arp.forwarded
                                == snapshots[0].arp.forwarded
                                && warm[1].context("missing warm queue one report")?.arp.received
                                    == snapshots[1].arp.received
                                && requests(&network.capture().stats()?) == before,
                            "cached traffic unexpectedly re-resolved the neighbor"
                        );
                        for owner in [0, 1] {
                            let expired = neighbor_phase(
                                &phases,
                                &received,
                                NeighborPhase::Expire(owner),
                                &[owner],
                            )?[usize::try_from(owner)?]
                                .context("missing expired worker report")?;
                            if owner == 0 {
                                ensure!(
                                    expired.arp.forwarded > snapshots[0].arp.forwarded,
                                    "queue zero did not re-resolve its expired neighbor"
                                );
                            } else {
                                ensure!(
                                    expired.arp.received > snapshots[1].arp.received,
                                    "queue one did not relearn its expired neighbor through queue zero"
                                );
                            }
                            network.capture().wait(|stats| requests(stats) > before)?;
                            before = requests(&network.capture().stats()?);
                            snapshots = synchronize_neighbors(
                                &phases,
                                &received,
                                expired.arp.forwarded.max(expired.arp.received),
                            )?;
                        }
                        phases.send(NeighborPhase::Stop)?;
                        Ok(())
                    })();
                    if result.is_err() {
                        shutdown.request();
                    }
                    let echoes = tasks.into_iter().try_for_each(|task| {
                        task.join()
                            .map_err(|panic| anyhow::anyhow!("neighbor Linux peer panicked: {panic:?}"))?
                    });
                    result?;
                    echoes
                })
            },
        )
    };
    if remote == ROUTED_PEER {
        network.run_in_peer(exercise)?;
    } else {
        exercise()?;
    }
    let packets = steering.packets()?;
    for owner in [0, 1] {
        ensure!(
            flows
                .iter()
                .zip(&packets)
                .any(|((_, queue), count)| *queue == owner && *count > 0),
            "queue {owner} received no neighbor-test TCP traffic"
        );
    }
    ensure!(
        multi_queue::tcp_program_id(network)?.is_none(),
        "neighbor expiry test left XDP attached"
    );
    Ok(())
}

#[test]
fn rss_selected_clients_on_both_workers_follow_verified_reply_rules() -> Result<()> {
    multi_queue_tcp_topology(|network| {
        // Independently derive TC placements with a bit-by-bit reference hash.
        let queue = |port| reference_reply_queue(CLIENT, port);
        let flows: Vec<_> = (49152..49184)
            .map(|port| (port, queue(port) as usize))
            .collect();
        // Ten allocations (including cancellations) scan at most two candidates
        // each, regardless of worker interleaving, within these 32 fixed rules.
        ensure!(
            flows.windows(2).all(|pair| pair[0].1 != pair[1].1),
            "fixture key must alternate queue eligibility on adjacent ports"
        );
        let steering = TcpSteering::for_active_opens(8001, &flows)?;
        let listener = LinuxListener::bind((CLIENT, 8001))?;
        listener.set_nonblocking(true)?;
        let app = XdpApp::new("server0", ADDRESS)
            .queues([1, 0])
            .mode(XdpMode::Native)
            .tcp_active_open_rss(RssConfig::from_verified_parameters(
                RSS_KEY.to_vec(),
                RSS_TABLE.to_vec(),
            )?);
        network.with_app(
            app,
            |worker| async move {
                // Cancel before the reactor can submit a SYN; cleanup still owns the port.
                let mut cancelled = Box::pin(TcpStream::connect(
                    &worker.reactor,
                    SocketAddrV4::new(CLIENT, 8001),
                    TcpOptions::default(),
                ));
                let state = poll_fn(|cx| Poll::Ready(cancelled.as_mut().poll(cx))).await;
                ensure!(
                    state.is_pending(),
                    "RSS connect did not enter its cancellable pending state"
                );
                drop(cancelled);
                let mut tasks = tokio::task::JoinSet::new();
                for _ in 0..4 {
                    let reactor = worker.reactor.clone();
                    let owner = worker.queue_id;
                    tasks.spawn_local(async move {
                        let mut stream = TcpStream::connect(
                            &reactor,
                            SocketAddrV4::new(CLIENT, 8001),
                            TcpOptions::default(),
                        )
                        .await?;
                        stream.write_all(&owner.to_be_bytes()).await?;
                        client_echo(stream).await
                    });
                }
                while let Some(task) = tasks.join_next().await {
                    task??;
                }
                Ok(())
            },
            |_| {
                let deadline = Instant::now() + Duration::from_secs(10);
                let mut clients = Vec::new();
                let mut ports = BTreeSet::new();
                while clients.len() < 8 {
                    match listener.accept() {
                        Ok((mut stream, address)) => {
                            let port = address.port();
                            ensure!(
                                (49152..49184).contains(&port),
                                "port outside verified fixture: {port}"
                            );
                            ensure!(ports.insert(port), "duplicate outbound port {port}");
                            stream.set_read_timeout(Some(Duration::from_secs(8)))?;
                            let mut header = [0; 4];
                            stream.read_exact(&mut header)?;
                            let owner = u32::from_be_bytes(header);
                            ensure!(
                                owner == queue(port),
                                "reply tuple belongs to queue {}, not {owner}",
                                queue(port)
                            );
                            clients.push((stream, owner));
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            ensure!(Instant::now() < deadline, "RSS client accept deadline");
                            thread::sleep(Duration::from_millis(1));
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
                for owner in [0, 1] {
                    ensure!(
                        clients.iter().filter(|(_, queue)| *queue == owner).count() == 4,
                        "missing simultaneous connections on queue {owner}"
                    );
                }
                thread::scope(|scope| {
                    let tasks: Vec<_> = clients
                        .into_iter()
                        .map(|(stream, _)| scope.spawn(|| peer::echo_linux_stream(stream, false)))
                        .collect();
                    for task in tasks {
                        task.join().map_err(|panic| {
                            anyhow::anyhow!("Linux RSS peer panicked: {panic:?}")
                        })??;
                    }
                    Ok::<(), anyhow::Error>(())
                })
            },
        )?;
        let packets = steering.packets()?;
        for owner in [0, 1] {
            ensure!(
                flows
                    .iter()
                    .zip(&packets)
                    .filter(|((_, queue), _)| *queue == owner)
                    .map(|(_, count)| *count)
                    .sum::<u64>()
                    > 0,
                "queue {owner} reply steering saw no packets"
            );
        }
        ensure!(
            multi_queue::tcp_program_id(network)?.is_none(),
            "RSS client app left XDP attached"
        );
        Ok(())
    })
}

#[test]
fn rss_query_rejects_unreported_veth_settings_without_attaching() -> Result<()> {
    multi_queue_tcp_topology(|network| {
        network.run_in_server(|| {
            let error = RssConfig::query("server0")
                .err()
                .context("veth unexpectedly reported RSS")?;
            ensure!(
                error.kind() == std::io::ErrorKind::Unsupported,
                "unexpected RSS query failure: {error}"
            );
            Ok(())
        })?;
        ensure!(
            multi_queue::tcp_program_id(network)?.is_none(),
            "RSS query attached XDP"
        );
        Ok(())
    })
}

#[test]
fn shutdown_cancels_pending_callbacks_and_local_tasks() -> Result<()> {
    multi_queue_tcp_topology(|network| {
        let app = XdpApp::new("server0", ADDRESS)
            .queues([0, 1])
            .mode(XdpMode::Native);
        let (ready, received) = mpsc::sync_channel(2);
        network.with_app(
            app,
            move |worker| {
                let ready = ready.clone();
                async move {
                    let mut listener =
                        TcpListener::bind(&worker.reactor, 8000, 1, TcpOptions::default())?;
                    // This unjoined task and its listener must be dropped with the LocalSet.
                    let mut background =
                        TcpListener::bind(&worker.reactor, 8002, 1, TcpOptions::default())?;
                    tokio::task::spawn_local(async move { background.accept().await });
                    ready.try_send(worker.queue_id)?;
                    listener.accept().await?;
                    bail!("pending callback unexpectedly accepted a connection");
                }
            },
            |shutdown| {
                let first = received.recv_timeout(Duration::from_secs(3))?;
                let second = received.recv_timeout(Duration::from_secs(3))?;
                ensure!(first != second, "duplicate callback readiness");
                shutdown.request();
                Ok(())
            },
        )?;
        ensure!(
            multi_queue::tcp_program_id(network)?.is_none(),
            "shutdown left XDP attached"
        );
        Ok(())
    })
}

#[test]
fn completed_callbacks_cancel_socket_owning_local_tasks() -> Result<()> {
    topology(false, |network| {
        let (ready, received) = mpsc::sync_channel(1);
        let started = Instant::now();
        network.with_app(
            XdpApp::new("server0", ADDRESS),
            move |worker| {
                let ready = ready.clone();
                async move {
                    let socket = UdpSocket::bind(&worker.reactor, 9000, UdpOptions::default())?;
                    let (task_alive, cancelled) = tokio::sync::oneshot::channel::<()>();
                    tokio::task::spawn_local(async move {
                        let _socket = socket;
                        let _task_alive = task_alive;
                        std::future::pending::<()>().await;
                    });
                    ready.try_send(cancelled)?;
                    Ok(())
                }
            },
            |_| {
                let cancelled = received.recv_timeout(Duration::from_secs(3))?;
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_time()
                    .build()?;
                let result = runtime.block_on(async {
                    tokio::time::timeout(Duration::from_secs(3), cancelled).await
                })?;
                ensure!(result.is_err(), "pending task unexpectedly completed");
                Ok(())
            },
        )?;
        ensure!(
            started.elapsed() < Duration::from_secs(3),
            "callback completion did not cancel leftover tasks promptly"
        );
        ensure!(
            multi_queue::tcp_program_id(network)?.is_none(),
            "completed shutdown left XDP attached"
        );
        Ok(())
    })
}

#[test]
fn startup_failure_prevents_all_callbacks() -> Result<()> {
    // Test failure before any bind and after one bind, with fresh kernel pools.
    for queues in [[2, 0], [0, 2]] {
        multi_queue_tcp_topology(|network| {
            let called = Arc::new(AtomicBool::new(false));
            let observed = called.clone();
            let error = network
                .run_in_server(|| {
                    XdpApp::new("server0", ADDRESS)
                        .queues(queues)
                        .mode(XdpMode::Native)
                        .run(move |_| {
                            observed.store(true, Ordering::SeqCst);
                            async { Ok(()) }
                        })
                })
                .err()
                .context("unavailable queue did not fail startup")?;
            ensure!(
                format!("{error:#}").contains("queue 2"),
                "startup cause lost: {error:#}"
            );
            ensure!(
                !called.load(Ordering::SeqCst),
                "callback ran before all stacks were ready"
            );
            ensure!(
                multi_queue::tcp_program_id(network)?.is_none(),
                "startup rollback left XDP attached"
            );
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn callback_error_and_panic_stop_the_group() -> Result<()> {
    for (queue, panic) in [(0, false), (1, false), (0, true), (1, true)] {
        multi_queue_tcp_topology(|network| {
            let error = network
                .run_in_server(|| {
                    XdpApp::new("server0", ADDRESS)
                        .queues([0, 1])
                        .mode(XdpMode::Native)
                        .run(move |worker| async move {
                            if worker.queue_id == queue {
                                if panic {
                                    panic!("deliberate callback panic");
                                }

                                bail!("deliberate callback error");
                            }
                            std::future::pending::<()>().await;
                            Ok(())
                        })
                })
                .err()
                .context("callback failure reported success")?;
            let message = format!("{error:#}");
            ensure!(
                message.contains(&format!("queue {queue}"))
                    && message.contains(if panic {
                        "deliberate callback panic"
                    } else {
                        "deliberate callback error"
                    }),
                "callback failure cause lost: {message}"
            );
            ensure!(
                multi_queue::tcp_program_id(network)?.is_none(),
                "callback failure left XDP attached"
            );
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn peer_panic_after_traffic_stops_all_workers() -> Result<()> {
    multi_queue_tcp_topology(|network| {
        let _steering = TcpSteering::new(&[(43000, 0), (43001, 1)])?;
        let (ready, received) = mpsc::sync_channel(2);
        let exercised = AtomicBool::new(false);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            network
                .with_app(
                    XdpApp::new("server0", ADDRESS)
                        .queues([0, 1])
                        .mode(XdpMode::Native),
                    |worker| {
                        let ready = ready.clone();
                        async move {
                            let mut listener =
                                TcpListener::bind(&worker.reactor, 8000, 1, TcpOptions::default())?;
                            ready.try_send(worker.queue_id)?;
                            let mut stream = listener.accept().await?;
                            let mut data = [0; 4096];
                            loop {
                                let length = stream.read(&mut data).await?;
                                if length == 0 {
                                    break;
                                }
                                stream.write_all(&data[..length]).await?;
                            }
                            stream.close().await?;
                            std::future::pending::<()>().await;
                            Ok(())
                        }
                    },
                    |_| {
                        let first = received.recv_timeout(Duration::from_secs(3))?;
                        let second = received.recv_timeout(Duration::from_secs(3))?;
                        ensure!(first != second, "duplicate worker readiness");
                        for port in [43000, 43001] {
                            peer::transfer_stream(
                                peer::connect_from(port)?,
                                b"cleanup-after-panic",
                                4096,
                                false,
                            )?;
                        }
                        exercised.store(true, Ordering::SeqCst);
                        panic!("deliberate peer cleanup probe");
                    },
                )
                .expect("runner cleanup before peer panic");
        }));
        ensure!(
            exercised.load(Ordering::SeqCst) && result.is_err(),
            "peer panic happened before verified traffic"
        );
        ensure!(
            multi_queue::tcp_program_id(network)?.is_none(),
            "peer panic left XDP attached"
        );
        Ok(())
    })
}
