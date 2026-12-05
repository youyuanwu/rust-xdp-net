use std::{
    io,
    net::{SocketAddr, SocketAddrV4, UdpSocket as LinuxSocket},
    sync::{Barrier, mpsc},
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use smoltcp::wire::Ipv4Cidr;
use tokio::{sync::watch, time::timeout};
use xdp_net::{
    XdpApp, XdpMode,
    runtime::ReactorStats,
    tcp::{TcpListener, TcpOptions},
    udp::{MAX_DATAGRAM_SIZE, UdpOptions, UdpSocket},
};
use xdp_net_test::{
    CLIENT, MIB, Network, ROUTED_PEER, SERVER,
    multi_queue::{self, UdpSteering},
    multi_queue_tcp_topology, routed_tcp_topology, topology,
};

const PORT: u16 = 9000;
const ADDRESS: Ipv4Cidr = Ipv4Cidr::new(SERVER, 24);
const DEADLINE: Duration = Duration::from_secs(3);
const DATA_PACKETS: usize = 3 + MIB.div_ceil(MAX_DATAGRAM_SIZE);

fn linux_socket(address: std::net::Ipv4Addr) -> Result<LinuxSocket> {
    linux_socket_at(address, 0)
}

fn linux_socket_at(address: std::net::Ipv4Addr, port: u16) -> Result<LinuxSocket> {
    let socket = LinuxSocket::bind((address, port))?;
    socket.set_read_timeout(Some(DEADLINE))?;
    socket.set_write_timeout(Some(DEADLINE))?;
    Ok(socket)
}

fn exchange(peer: &LinuxSocket, data: &[u8]) -> Result<()> {
    ensure!(
        peer.send_to(data, (SERVER, PORT))? == data.len(),
        "partial Linux UDP send"
    );
    let mut buffer = [0; MAX_DATAGRAM_SIZE + 1];
    let (length, source) = peer.recv_from(&mut buffer)?;
    ensure!(
        &buffer[..length] == data && source == SocketAddr::from((SERVER, PORT)),
        "Linux UDP echo payload/boundary/source mismatch"
    );
    Ok(())
}

fn echo_payloads(peer: &LinuxSocket, skip: usize) -> Result<()> {
    let mut bytes = 0;
    for data in payloads().skip(skip) {
        exchange(peer, &data)?;
        bytes += data.len();
    }
    ensure!(
        bytes >= MIB,
        "less than 1 MiB of exact UDP payload exchanged"
    );
    ensure!(
        peer.send_to(b"done", (SERVER, PORT))? == 4,
        "partial completion"
    );
    Ok(())
}

fn payloads() -> impl Iterator<Item = Vec<u8>> {
    [0, 1, 17]
        .into_iter()
        .chain(std::iter::repeat_n(
            MAX_DATAGRAM_SIZE,
            MIB.div_ceil(MAX_DATAGRAM_SIZE),
        ))
        .enumerate()
        .map(|(index, size)| {
            (0..size)
                .map(|offset| (offset as u8).wrapping_mul(31) ^ index as u8)
                .collect()
        })
}

#[test]
fn linux_peer_echo_preserves_datagrams_metadata_and_tcp_port_coexistence() -> Result<()> {
    topology(false, |network| {
        let peer = linux_socket(CLIENT)?;
        let expected_peer = peer.local_addr()?;
        let (ready, received) = mpsc::sync_channel(1);
        network.with_app(
            XdpApp::new("server0", ADDRESS),
            move |worker| {
                let ready = ready.clone();
                async move {
                    let mut socket = UdpSocket::bind(&worker.reactor, PORT, UdpOptions::default())?;
                    let _tcp = TcpListener::bind(&worker.reactor, PORT, 1, TcpOptions::default())?;
                    ready.try_send(())?;
                    let mut buffer = [0; MAX_DATAGRAM_SIZE];
                    for expected in payloads() {
                        let (length, meta) = timeout(DEADLINE, socket.recv_from(&mut buffer))
                            .await
                            .context("UDP server receive deadline")??;
                        ensure!(
                            buffer[..length] == expected,
                            "UDP server payload/boundary mismatch"
                        );
                        let smoltcp::wire::IpAddress::Ipv4(source) = meta.endpoint.addr;
                        ensure!(
                            SocketAddr::V4(SocketAddrV4::new(source, meta.endpoint.port))
                                == expected_peer
                                && meta.local_address == Some(SERVER.into()),
                            "incorrect UDP receive metadata: {meta:?}"
                        );
                        timeout(
                            DEADLINE,
                            socket.send_to(
                                &buffer[..length],
                                SocketAddrV4::new(source, meta.endpoint.port),
                            ),
                        )
                        .await
                        .context("UDP echo send deadline")??;
                    }
                    // The peer acknowledges receipt of the final echo before drop discards TX.
                    let (length, _) = timeout(DEADLINE, socket.recv_from(&mut buffer))
                        .await
                        .context("UDP completion deadline")??;
                    ensure!(&buffer[..length] == b"done", "missing UDP completion");
                    Ok(())
                }
            },
            |_| {
                received.recv_timeout(DEADLINE)?;
                echo_payloads(&peer, 0)
            },
        )?;
        network
            .capture()
            .wait(|stats| stats.udp_packets >= 2 * (3 + MIB.div_ceil(MAX_DATAGRAM_SIZE)) as u64)?;
        network
            .capture()
            .wait(|stats| stats.arp_requests > 0 && stats.arp_replies > 0)
    })
}

#[test]
fn gateway_client_reaches_linux_peer_with_ephemeral_udp_port() -> Result<()> {
    routed_tcp_topology(1, |network| {
        network.run_in_peer(|| {
            let peer = linux_socket(ROUTED_PEER)?;
            let SocketAddr::V4(remote) = peer.local_addr()? else {
                anyhow::bail!("expected IPv4 peer");
            };
            network.with_app(
                XdpApp::new("server0", ADDRESS).gateway(CLIENT),
                move |worker| async move {
                    let mut socket = UdpSocket::bind(&worker.reactor, 0, UdpOptions::default())?;
                    ensure!(
                        socket.local_addr()?.port() >= 49152,
                        "UDP port is not ephemeral"
                    );
                    let mut buffer = [0; MAX_DATAGRAM_SIZE];
                    for data in payloads() {
                        timeout(DEADLINE, socket.send_to(&data, remote))
                            .await
                            .context("routed UDP send deadline")??;
                        let (length, meta) = timeout(DEADLINE, socket.recv_from(&mut buffer))
                            .await
                            .context("routed UDP receive deadline")??;
                        ensure!(
                            buffer[..length] == data
                                && meta.endpoint.addr == ROUTED_PEER.into()
                                && meta.endpoint.port == remote.port()
                                && meta.local_address == Some(SERVER.into()),
                            "routed UDP payload/metadata mismatch"
                        );
                    }
                    Ok(())
                },
                |_| {
                    let mut buffer = [0; MAX_DATAGRAM_SIZE + 1];
                    let mut owner = None;
                    for expected in payloads() {
                        let (length, source) = peer.recv_from(&mut buffer)?;
                        ensure!(
                            buffer[..length] == expected,
                            "routed Linux UDP payload mismatch"
                        );
                        ensure!(source.ip() == SERVER, "UDP used the gateway as its source");
                        if let Some(owner) = owner {
                            ensure!(source == owner, "UDP local endpoint changed");
                        } else {
                            owner = Some(source);
                        }
                        ensure!(
                            peer.send_to(&buffer[..length], source)? == length,
                            "partial routed echo"
                        );
                    }
                    Ok(())
                },
            )
        })?;
        network.capture().wait(|stats| {
            stats.arp_targets.contains(&CLIENT)
                && stats
                    .udp_destinations
                    .contains(&(ROUTED_PEER, [2, 0, 0, 0, 0, 1]))
        })?;
        ensure!(
            !network
                .capture()
                .stats()?
                .arp_targets
                .contains(&ROUTED_PEER),
            "routed UDP incorrectly ARPed the remote peer"
        );
        Ok(())
    })
}

#[test]
fn multiqueue_udp_clients_are_rejected_without_stopping_tcp_workers() -> Result<()> {
    multi_queue_tcp_topology(|network| {
        let (ready, received) = mpsc::sync_channel(2);
        network.with_app(
            XdpApp::new("server0", ADDRESS)
                .queues([0, 1])
                .mode(XdpMode::Native),
            move |worker| {
                let ready = ready.clone();
                async move {
                    let result = UdpSocket::bind(&worker.reactor, PORT, UdpOptions::default());
                    ensure!(
                        matches!(result, Err(error) if error.kind() == io::ErrorKind::Unsupported),
                        "multi-queue UDP did not reject unverified placement"
                    );
                    ensure!(
                        worker.reactor.socket_count() == 0,
                        "guard allocated a socket"
                    );
                    let _tcp = TcpListener::bind(&worker.reactor, PORT, 1, TcpOptions::default())?;
                    ready.try_send(worker.queue_id)?;
                    Ok(())
                }
            },
            |_| {
                let first = received.recv_timeout(DEADLINE)?;
                let second = received.recv_timeout(DEADLINE)?;
                ensure!(first != second, "both workers did not exercise the guard");
                Ok(())
            },
        )
    })
}

#[test]
fn multiqueue_servers_keep_flow_ownership_and_share_arp() -> Result<()> {
    multi_queue_tcp_topology(|network| multi_queue_server_case(network, false))
}

#[test]
fn multiqueue_servers_reply_to_routed_peers_through_gateway() -> Result<()> {
    routed_tcp_topology(2, |network| multi_queue_server_case(network, true))
}

fn multi_queue_server_case(network: &Network, routed: bool) -> Result<()> {
    const FIRST_PORT: u16 = 42000;
    let remote = if routed { ROUTED_PEER } else { CLIENT };
    let flows: Vec<_> = (0..4u16)
        .map(|index| (FIRST_PORT + index, usize::from(index % 2)))
        .collect();
    let steering = UdpSteering::from_remote(remote, PORT, &flows)?;
    let (ready, received) = mpsc::sync_channel(2);
    let (reports, observed) = mpsc::sync_channel(2);
    let mut app = XdpApp::new("server0", ADDRESS)
        .queues([1, 0])
        .mode(XdpMode::Native);
    if routed {
        app = app.gateway(CLIENT);
    }
    let run = move || {
        let clients: Vec<_> = flows
            .iter()
            .map(|(port, _)| linux_socket_at(remote, *port))
            .collect::<Result<_>>()?;
        network.with_app(
            app,
            move |worker| {
                let (ready, reports) = (ready.clone(), reports.clone());
                async move {
                    let mut socket =
                        UdpSocket::bind_server(&worker.reactor, PORT, UdpOptions::default())?;
                    let _tcp = TcpListener::bind(&worker.reactor, PORT, 1, TcpOptions::default())?;
                    ready.try_send(worker.queue_id)?;
                    let mut expected = [payloads(), payloads()];
                    let mut complete = [false; 2];
                    let mut bytes = [0usize; 2];
                    let mut buffer = [0; MAX_DATAGRAM_SIZE];
                    let mut timer = tokio::time::interval(Duration::from_millis(1));
                    let (mut ticks, mut max_gap, mut last) = (0, Duration::ZERO, Instant::now());
                    while !complete.iter().all(|done| *done) {
                        let (length, meta) = timeout(DEADLINE, async {
                            loop {
                                tokio::select! {
                                    result = socket.recv_from(&mut buffer) => break result,
                                    _ = timer.tick() => {
                                        ticks += 1;
                                        max_gap = max_gap.max(last.elapsed());
                                        last = Instant::now();
                                    }
                                }
                            }
                        })
                        .await
                        .context("multi-queue UDP receive deadline")??;
                        let smoltcp::wire::IpAddress::Ipv4(source) = meta.endpoint.addr;
                        let port = meta.endpoint.port;
                        ensure!(
                            source == remote
                                && meta.local_address == Some(SERVER.into())
                                && (FIRST_PORT..FIRST_PORT + 4).contains(&port)
                                && u32::from((port - FIRST_PORT) % 2) == worker.queue_id,
                            "UDP tuple arrived on wrong worker {}: {meta:?}",
                            worker.queue_id
                        );
                        let slot = usize::from((port - FIRST_PORT) / 2);
                        ensure!(!complete[slot], "UDP flow sent data after completion");
                        if let Some(data) = expected[slot].next() {
                            ensure!(
                                buffer[..length] == data,
                                "multi-queue UDP payload/boundary/order mismatch"
                            );
                            bytes[slot] += length;
                            timeout(
                                DEADLINE,
                                socket.send_to(&buffer[..length], SocketAddrV4::new(source, port)),
                            )
                            .await
                            .context("multi-queue UDP reply deadline")??;
                        } else {
                            ensure!(&buffer[..length] == b"done", "missing UDP peer completion");
                            complete[slot] = true;
                        }
                    }
                    ensure!(
                        bytes.iter().all(|bytes| *bytes >= MIB)
                            && ticks > 0
                            && max_gap < Duration::from_millis(500),
                        "UDP worker {} incomplete payload/timer progress",
                        worker.queue_id
                    );
                    reports.try_send((
                        worker.queue_id,
                        thread::current().id(),
                        bytes,
                        worker.reactor.statistics().arp,
                    ))?;
                    Ok(())
                }
            },
            |_| {
                let first = received.recv_timeout(DEADLINE)?;
                let second = received.recv_timeout(DEADLINE)?;
                ensure!(first != second, "duplicate UDP server readiness");
                // Queue one must reply with a cold cache before the other flows start.
                exchange(&clients[1], &[])?;
                let barrier = Barrier::new(clients.len());
                thread::scope(|scope| {
                    let clients: Vec<_> = clients
                        .into_iter()
                        .enumerate()
                        .map(|(index, peer)| {
                            let barrier = &barrier;
                            scope.spawn(move || {
                                barrier.wait();
                                echo_payloads(&peer, usize::from(index == 1))
                            })
                        })
                        .collect();
                    let mut errors = Vec::new();
                    for client in clients {
                        match client.join() {
                            Ok(Ok(())) => {}
                            Ok(Err(error)) => errors.push(format!("{error:#}")),
                            Err(panic) => {
                                errors.push(format!("Linux UDP client panicked: {panic:?}"))
                            }
                        }
                    }
                    ensure!(
                        errors.is_empty(),
                        "multi-queue UDP peers failed: {}",
                        errors.join("; ")
                    );
                    Ok(())
                })
            },
        )
    };
    if routed {
        network.run_in_peer(run)?;
    } else {
        run()?;
    }
    let mut reports = [
        observed.recv_timeout(DEADLINE)?,
        observed.recv_timeout(DEADLINE)?,
    ];
    reports.sort_by_key(|report| report.0);
    ensure!(
        reports[0].0 == 0
            && reports[1].0 == 1
            && reports[0].1 != reports[1].1
            && reports
                .iter()
                .all(|report| report.1 != thread::current().id()),
        "UDP workers did not retain distinct thread-local owners"
    );
    ensure!(
        reports[0].3.forwarded > 0
            && reports[0].3.forwarded == reports[1].3.received
            && reports[1].3.forwarded == 0
            && reports[0].3.received == 0
            && reports
                .iter()
                .all(|report| report.3.unexpected_queue == 0 && report.3.disconnected == 0),
        "UDP ARP producer/consumer accounting mismatch: {reports:?}"
    );
    ensure!(
        steering
            .packets()?
            .iter()
            .all(|count| *count == (DATA_PACKETS + 1) as u64),
        "incorrect UDP flow steering packet counts"
    );
    network
        .capture()
        .wait(|stats| stats.udp_packets >= (4 * (2 * DATA_PACKETS + 1)) as u64)?;
    if routed {
        network.capture().wait(|stats| {
            stats.arp_targets.contains(&CLIENT)
                && stats
                    .udp_destinations
                    .contains(&(ROUTED_PEER, [2, 0, 0, 0, 0, 1]))
        })?;
        ensure!(
            !network
                .capture()
                .stats()?
                .arp_targets
                .contains(&ROUTED_PEER),
            "UDP server ARPed an off-subnet client"
        );
    }
    ensure!(
        multi_queue::tcp_program_id(network)?.is_none(),
        "UDP workers left XDP attached"
    );
    Ok(())
}

#[derive(Clone, Copy)]
enum PressurePhase {
    Waiting,
    Arm,
    Observe(usize),
    Snapshot,
    Resume,
}

#[derive(Debug)]
enum PressureReport {
    Armed(ReactorStats),
    Observed(usize, ReactorStats),
    Snapshot(ReactorStats),
    Complete(ReactorStats),
}

#[test]
fn multiqueue_receive_pressure_isolated_and_recovers_after_loss() -> Result<()> {
    multi_queue_tcp_topology(|network| {
        let steering = UdpSteering::new(PORT, &[(43000, 0), (43001, 1)])?;
        let held = linux_socket_at(CLIENT, 43000)?;
        let active = linux_socket_at(CLIENT, 43001)?;
        let (phases, phase) = watch::channel(PressurePhase::Waiting);
        let (ready, received) = mpsc::sync_channel(2);
        let (reports, observed) = mpsc::sync_channel(1);
        let (done, completed) = mpsc::sync_channel(1);
        network.with_app(
                            XdpApp::new("server0", ADDRESS).queues([0, 1]).mode(XdpMode::Native),
                            move |worker| {
                                let (ready, reports, done, mut phase) =
                                    (ready.clone(), reports.clone(), done.clone(), phase.clone());
                                async move {
                                    let options = if worker.queue_id == 0 {
                                        UdpOptions { rx_packets: 1, rx_bytes: MAX_DATAGRAM_SIZE, ..UdpOptions::default() }
                                    } else { UdpOptions::default() };
                                    let mut socket = UdpSocket::bind_server(&worker.reactor, PORT, options)?;
                                    ready.try_send(worker.queue_id)?;
                                    let mut buffer = [0; MAX_DATAGRAM_SIZE];
                                    if worker.queue_id == 1 {
                                        for data in std::iter::once(b"warmup".to_vec()).chain(payloads()) {
                                            let (length, meta) = timeout(DEADLINE, socket.recv_from(&mut buffer))
                                                .await.context("active UDP worker receive deadline")??;
                                            ensure!(
                                                buffer[..length] == data && meta.endpoint.addr == CLIENT.into()
                                                    && meta.endpoint.port == 43001 && meta.local_address == Some(SERVER.into()),
                                                "active UDP worker payload/ownership mismatch"
                                            );
                                            timeout(DEADLINE, socket.send_to(&buffer[..length], SocketAddrV4::new(CLIENT, 43001)))
                                                .await.context("active UDP worker reply deadline")??;
                                        }
                                        let (length, _) = timeout(DEADLINE, socket.recv_from(&mut buffer))
                                            .await.context("active UDP completion deadline")??;
                                        ensure!(&buffer[..length] == b"done", "active UDP completion missing");
                                        done.try_send(worker.reactor.statistics())?;
                                        return Ok(());
                                    }
                                    let (mut last_rx, mut sequence) = (0, 0);
                                    loop {
                                        phase.changed().await.context("UDP pressure controller closed")?;
                                        let command = *phase.borrow_and_update();
                                        match command {
                                            PressurePhase::Waiting => anyhow::bail!("unexpected UDP pressure phase"),
                                            PressurePhase::Arm => {
                                                let round = worker.reactor.statistics().rounds;
                                                timeout(DEADLINE, async {
                                                    while worker.reactor.statistics().rounds <= round {
                                                        tokio::task::yield_now().await;
                                                    }
                                                }).await.context("UDP pressure arm deadline")?;
                                                let stats = worker.reactor.statistics();
                                                last_rx = stats.counters.rx_received;
                                                reports.try_send(PressureReport::Armed(stats))?;
                                            }
                                            PressurePhase::Observe(index) => {
                                                ensure!(index == sequence + 1 && index <= 3, "incorrect pressure sequence");
                                                let stats = timeout(DEADLINE, async {
                                                    loop {
                                                        let stats = worker.reactor.statistics();
                                                        if stats.counters.rx_received > last_rx { break stats; }
                                                        tokio::task::yield_now().await;
                                                    }
                                                }).await.context("UDP pressure ingress deadline")?;
                                                ensure!(stats.counters.rx_received == last_rx + 1, "unexpected pressure ingress");
                                                last_rx = stats.counters.rx_received;
                                                sequence = index;
                                                reports.try_send(PressureReport::Observed(index, stats))?;
                                            }
                                            PressurePhase::Snapshot => {
                                                reports.try_send(PressureReport::Snapshot(worker.reactor.statistics()))?;
                                            }
                                            PressurePhase::Resume => break,
                                        }
                                    }
                                    ensure!(sequence == 3, "UDP receive pressure was not established");
                                    let (length, meta) = socket.try_recv_from(&mut buffer)?;
                                    ensure!(
                                        &buffer[..length] == b"held" && meta.endpoint.addr == CLIENT.into()
                                            && meta.endpoint.port == 43000,
                                        "pressure did not preserve the first datagram"
                                    );
                                    ensure!(
                                        matches!(socket.try_recv_from(&mut [0]), Err(error) if error.kind() == io::ErrorKind::WouldBlock),
                                        "full UDP inbox retained the excess datagrams"
                                    );
                                    socket.send_to(b"held", SocketAddrV4::new(CLIENT, 43000)).await?;
                                    let (length, meta) = timeout(DEADLINE, socket.recv_from(&mut buffer))
                                        .await.context("UDP pressure recovery deadline")??;
                                    ensure!(
                                        &buffer[..length] == b"recovered" && meta.endpoint.addr == CLIENT.into()
                                            && meta.endpoint.port == 43000,
                                        "UDP pressure recovery payload/ownership mismatch"
                                    );
                                    socket.send_to(b"recovered", SocketAddrV4::new(CLIENT, 43000)).await?;
                                    let (length, _) = timeout(DEADLINE, socket.recv_from(&mut buffer))
                                        .await.context("UDP pressure completion deadline")??;
                                    ensure!(&buffer[..length] == b"done", "UDP pressure completion missing");
                                    reports.try_send(PressureReport::Complete(worker.reactor.statistics()))?;
                                    Ok(())
                                }
                            },
                            |_| {
                                let first = received.recv_timeout(DEADLINE)?;
                                let second = received.recv_timeout(DEADLINE)?;
                                ensure!(first != second, "duplicate UDP pressure readiness");
                                exchange(&active, b"warmup")?;
                                phases.send_replace(PressurePhase::Arm);
                                let armed = match observed.recv_timeout(DEADLINE)? {
                                    PressureReport::Armed(stats) => stats,
                                    report => anyhow::bail!("expected armed UDP worker: {report:?}"),
                                };
                                let mut before = armed;
                                for (index, data) in [b"held".as_slice(), b"drop1", b"drop2"].into_iter().enumerate() {
                                    ensure!(held.send_to(data, (SERVER, PORT))? == data.len(), "partial pressure send");
                                    phases.send_replace(PressurePhase::Observe(index + 1));
                                    before = match observed.recv_timeout(DEADLINE)? {
                                        PressureReport::Observed(sequence, stats) if sequence == index + 1 => stats,
                                        report => anyhow::bail!("incorrect UDP pressure report: {report:?}"),
                                    };
                                    ensure!(
                                        before.counters.rx_received == armed.counters.rx_received + (index + 1) as u64,
                                        "pressure datagrams were not processed by queue zero"
                                    );
                                }
                                echo_payloads(&active, 0)?;
                                let active_stats = completed.recv_timeout(DEADLINE)?;
                                ensure!(active_stats.arp.received > 0, "active UDP worker did not use shared ARP");
                                phases.send_replace(PressurePhase::Snapshot);
                                let snapshot = match observed.recv_timeout(DEADLINE)? {
                                    PressureReport::Snapshot(stats) => stats,
                                    report => anyhow::bail!("expected UDP pressure snapshot: {report:?}"),
                                };
                                ensure!(
                                    snapshot.rounds > before.rounds
                                        && snapshot.counters.rx_received == before.counters.rx_received,
                                    "held UDP consumer stopped its reactor or consumed additional ingress"
                                );
                                phases.send_replace(PressurePhase::Resume);
                                let mut buffer = [0; MAX_DATAGRAM_SIZE + 1];
                                let (length, source) = held.recv_from(&mut buffer)?;
                                ensure!(&buffer[..length] == b"held" && source == SocketAddr::from((SERVER, PORT)),
                                    "held UDP reply mismatch");
                                exchange(&held, b"recovered")?;
                                ensure!(held.send_to(b"done", (SERVER, PORT))? == 4, "partial pressure completion");
                                match observed.recv_timeout(DEADLINE)? {
                                    PressureReport::Complete(stats) => ensure!(stats.rounds > snapshot.rounds, "UDP did not recover"),
                                    report => anyhow::bail!("expected UDP recovery completion: {report:?}"),
                                }
                                Ok(())
                            },
                        )?;
        ensure!(
            steering.packets()? == [5, (DATA_PACKETS + 2) as u64],
            "UDP pressure flow steering counts mismatch"
        );
        ensure!(
            multi_queue::tcp_program_id(network)?.is_none(),
            "UDP pressure left XDP attached"
        );
        Ok(())
    })
}
