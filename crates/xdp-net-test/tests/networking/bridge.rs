use std::{
    future::{Future, poll_fn},
    io::{self, Read, Write},
    net::{SocketAddr, SocketAddrV4, TcpListener as LinuxListener, UdpSocket as LinuxUdpSocket},
    pin::Pin,
    sync::mpsc,
    task::Poll,
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use futures_util::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use smoltcp::wire::Ipv4Cidr;
use xdp_net::{
    ShutdownHandle, XdpApp, XdpMode,
    bridge::{BridgeTcpStream, TcpBridge, XdpBridge},
    tcp::{RssConfig, TcpOptions},
    udp::{MAX_DATAGRAM_SIZE, RssConfig as UdpRssConfig, UdpOptions},
};
use xdp_net_test::{
    CLIENT, MIB, Network, ROUTED_PEER, SERVER,
    multi_queue::{self, TcpSteering, UdpSteering},
    multi_queue_tcp_topology, peer, routed_tcp_topology, topology,
};

fn runtime() -> io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
}

const UDP_PACKETS: usize = 3 + MIB.div_ceil(MAX_DATAGRAM_SIZE);
const UDP_KEY: [u8; 16] = [
    0x4e, 0x57, 0x18, 0x95, 0x82, 0xd2, 0x27, 0x18, 0x46, 0x58, 0x9c, 0x00, 0xc6, 0x27, 0xc0, 0x86,
];
const UDP_TABLE: [u32; 4] = [1, 1, 0, 0];

fn udp_payload(index: usize) -> Vec<u8> {
    let length = match index {
        0 => 0,
        1 => 1,
        2 => 17,
        _ => MAX_DATAGRAM_SIZE,
    };
    (0..length)
        .map(|offset| (offset as u8).wrapping_mul(31) ^ index as u8)
        .collect()
}

fn linux_udp(address: std::net::Ipv4Addr, port: u16) -> io::Result<LinuxUdpSocket> {
    let socket = LinuxUdpSocket::bind((address, port))?;
    socket.set_read_timeout(Some(Duration::from_secs(3)))?;
    socket.set_write_timeout(Some(Duration::from_secs(3)))?;
    Ok(socket)
}

#[test]
fn udp_bind_echo_preserves_datagrams_and_metadata_on_external_runtime() -> Result<()> {
    topology(false, |network| {
        let bridge = XdpBridge::new([0])?;
        let workers = bridge.clone();
        let linux = linux_udp(CLIENT, 0)?;
        let expected = linux.local_addr()?;
        network.with_app(
            XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24)),
            move |worker| {
                let bridge = workers.clone();
                async move { bridge.run(worker).await }
            },
            |shutdown| {
                thread::scope(|scope| {
                    let (ready, received) = mpsc::sync_channel(1);
                    let peer = scope.spawn(move || -> Result<()> {
                        received.recv_timeout(Duration::from_secs(3))?;
                        let mut buffer = [0; MAX_DATAGRAM_SIZE];
                        for index in 0..UDP_PACKETS {
                            let payload = udp_payload(index);
                            ensure!(
                                linux.send_to(&payload, (SERVER, 9000))? == payload.len(),
                                "partial Linux UDP bridge send"
                            );
                            let (length, source) = linux.recv_from(&mut buffer)?;
                            ensure!(
                                buffer[..length] == payload
                                    && source == SocketAddr::from((SERVER, 9000)),
                                "UDP bridge echo mismatch"
                            );
                        }
                        linux.send_to(b"done", (SERVER, 9000))?;
                        Ok(())
                    });
                    let application = run_external(shutdown.clone(), async {
                        let socket = std::sync::Arc::new(
                            bridge.bind_udp(9000, UdpOptions::default()).await?,
                        );
                        let _tcp = bridge.listen(9000, 1, TcpOptions::default()).await?;
                        ready.try_send(())?;
                        tokio::spawn(async move {
                            let mut buffer = [0; MAX_DATAGRAM_SIZE];
                            let mut bytes = 0;
                            for index in 0..UDP_PACKETS {
                                let (length, metadata) =
                                    socket.recv_from_with_meta(&mut buffer).await?;
                                let smoltcp::wire::IpAddress::Ipv4(address) =
                                    metadata.endpoint.addr;
                                let source = SocketAddrV4::new(address, metadata.endpoint.port);
                                ensure!(
                                    buffer[..length] == udp_payload(index)
                                        && SocketAddr::V4(source) == expected
                                        && metadata.local_address == Some(SERVER.into()),
                                    "UDP bridge metadata/boundary mismatch"
                                );
                                ensure!(
                                    socket.send_to(&buffer[..length], source).await? == length,
                                    "partial bridge UDP send"
                                );
                                bytes += length;
                            }
                            ensure!(
                                bytes >= MIB && socket.statistics().rx_dropped == 0,
                                "UDP bridge lost paced traffic"
                            );
                            let (length, _) = socket.recv_from(&mut buffer).await?;
                            ensure!(&buffer[..length] == b"done", "missing final UDP receipt");
                            Ok::<_, anyhow::Error>(())
                        })
                        .await??;
                        Ok(())
                    });
                    let peer = peer.join().map_err(|panic| {
                        anyhow::anyhow!("UDP bridge Linux peer panicked: {panic:?}")
                    })?;
                    application?;
                    peer?;
                    ensure!(
                        !shutdown.is_requested(),
                        "XdpApp stopped before UDP runtime cleanup"
                    );
                    shutdown.request();
                    Ok(())
                })
            },
        )?;
        network
            .capture()
            .wait(|stats| stats.udp_packets >= (2 * UDP_PACKETS + 1) as u64)?;
        ensure!(
            multi_queue::tcp_program_id(network)?.is_none(),
            "UDP bridge left XDP attached"
        );
        Ok(())
    })
}

#[test]
fn udp_rss_clients_on_external_runtime_keep_worker_ownership() -> Result<()> {
    multi_queue_tcp_topology(|network| udp_bridge_clients(network, false))
}

#[test]
fn udp_rss_clients_on_external_runtime_reach_routed_peer() -> Result<()> {
    routed_tcp_topology(2, |network| udp_bridge_clients(network, true))
}

fn udp_bridge_clients(network: &Network, routed: bool) -> Result<()> {
    let remote_ip = if routed { ROUTED_PEER } else { CLIENT };
    let remote = SocketAddrV4::new(remote_ip, 9001);
    let flows: Vec<_> = (49152..49184)
        .map(|port| {
            Ok((
                port,
                multi_queue::reference_reply_queue(
                    &UDP_KEY,
                    &UDP_TABLE,
                    SocketAddrV4::new(SERVER, port),
                    remote,
                )? as usize,
            ))
        })
        .collect::<Result<_>>()?;
    let steering = UdpSteering::for_active_opens_from(remote_ip, 9001, &flows)?;
    let bridge = XdpBridge::new([0, 1])?;
    let workers = bridge.clone();
    let mut app = XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24))
        .queues([0, 1])
        .mode(XdpMode::Native)
        .udp_client_rss(UdpRssConfig::from_verified_parameters(
            UDP_KEY.to_vec(),
            UDP_TABLE.to_vec(),
        )?);
    if routed {
        app = app.gateway(CLIENT);
    }
    let run = || -> Result<()> {
        let linux = linux_udp(remote_ip, 9001)?;
        let (reports, reported) = mpsc::sync_channel(1);
        network.with_app(
            app,
            move |worker| {
                let bridge = workers.clone();
                async move { bridge.run(worker).await }
            },
            |shutdown| {
                thread::scope(|scope| {
                    let peer = scope.spawn(
                        move || -> Result<std::collections::BTreeSet<SocketAddrV4>> {
                            let mut peers = std::collections::BTreeMap::new();
                            let mut buffer = [0; MAX_DATAGRAM_SIZE];
                            for _ in 0..4 * UDP_PACKETS {
                                let (length, source) = linux.recv_from(&mut buffer)?;
                                let SocketAddr::V4(source) = source else {
                                    anyhow::bail!("expected IPv4 peer");
                                };
                                ensure!(
                                    *source.ip() == SERVER,
                                    "UDP bridge changed source address"
                                );
                                let index = peers.entry(source).or_insert(0);
                                ensure!(
                                    buffer[..length] == udp_payload(*index),
                                    "UDP bridge client order/payload mismatch"
                                );
                                *index += 1;
                                ensure!(
                                    linux.send_to(&buffer[..length], source)? == length,
                                    "partial UDP Linux echo"
                                );
                            }
                            ensure!(
                                peers.len() == 4
                                    && peers.values().all(|count| *count == UDP_PACKETS),
                                "missing UDP bridge clients"
                            );
                            Ok(peers.into_keys().collect())
                        },
                    );
                    let application = run_external(shutdown.clone(), async {
                        ensure!(
                            bridge
                                .bind_udp(0, UdpOptions::default())
                                .await
                                .err()
                                .context("ordinary multi-queue bind unexpectedly succeeded")?
                                .kind()
                                == io::ErrorKind::Unsupported,
                            "UDP bridge bypassed native bind guard"
                        );
                        let mut tasks = tokio::task::JoinSet::new();
                        for _ in 0..4 {
                            let bridge = bridge.clone();
                            tasks.spawn(async move {
                                let socket =
                                    bridge.connect_udp(remote, UdpOptions::default()).await?;
                                let local = socket.local_addr();
                                let queue = socket.queue_id();
                                ensure!(
                                    socket.peer_addr()? == remote
                                        && multi_queue::reference_reply_queue(
                                            &UDP_KEY, &UDP_TABLE, local, remote
                                        )? == queue,
                                    "UDP bridge RSS ownership mismatch"
                                );
                                let mut buffer = [0; MAX_DATAGRAM_SIZE];
                                for index in 0..UDP_PACKETS {
                                    let payload = udp_payload(index);
                                    ensure!(
                                        socket.send(&payload).await? == payload.len(),
                                        "partial UDP bridge client send"
                                    );
                                    let length = socket.recv(&mut buffer).await?;
                                    ensure!(
                                        buffer[..length] == payload,
                                        "UDP bridge client response mismatch"
                                    );
                                }
                                ensure!(
                                    socket.statistics().rx_dropped == 0,
                                    "UDP bridge lost paced replies"
                                );
                                Ok::<_, anyhow::Error>((local, queue))
                            });
                        }
                        let mut queues = Vec::new();
                        let mut ports = std::collections::BTreeSet::new();
                        while let Some(task) = tasks.join_next().await {
                            let (local, queue) = task??;
                            ensure!(ports.insert(local), "duplicate UDP bridge client");
                            queues.push(queue);
                        }
                        queues.sort();
                        ensure!(
                            queues == [0, 0, 1, 1],
                            "UDP bridge did not use both workers"
                        );
                        reports.try_send(ports)?;
                        Ok(())
                    });
                    let peer = peer.join().map_err(|panic| {
                        anyhow::anyhow!("UDP bridge Linux server panicked: {panic:?}")
                    })?;
                    application?;
                    ensure!(
                        peer? == reported.recv_timeout(Duration::from_secs(3))?,
                        "Linux and UDP bridge ports differ"
                    );
                    ensure!(
                        !shutdown.is_requested(),
                        "XdpApp stopped before UDP runtime cleanup"
                    );
                    shutdown.request();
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
    let counts = steering.packets()?;
    for queue in [0, 1] {
        ensure!(
            flows
                .iter()
                .zip(&counts)
                .any(|((_, owner), count)| *owner == queue && *count > 0),
            "missing UDP bridge reply traffic on queue {queue}"
        );
    }
    network
        .capture()
        .wait(|stats| stats.udp_packets >= (8 * UDP_PACKETS) as u64)?;
    if routed {
        network.capture().wait(|stats| {
            stats.arp_targets.contains(&CLIENT)
                && stats
                    .udp_destinations
                    .contains(&(ROUTED_PEER, [2, 0, 0, 0, 0, 1]))
        })?;
    }
    ensure!(
        multi_queue::tcp_program_id(network)?.is_none(),
        "UDP bridge clients left XDP attached"
    );
    Ok(())
}

#[test]
fn worker_shutdown_wakes_pending_udp_bridge_receive_without_empty_datagram() -> Result<()> {
    topology(false, |network| {
        let bridge = XdpBridge::new([0])?;
        let workers = bridge.clone();
        let linux = linux_udp(CLIENT, 9001)?;
        network.with_app(
            XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24)),
            move |worker| {
                let bridge = workers.clone();
                async move { bridge.run(worker).await }
            },
            |shutdown| {
                thread::scope(|scope| {
                    let (ready, received) = mpsc::sync_channel(1);
                    let application = scope.spawn(move || {
                        runtime()?.block_on(async {
                            let socket = bridge
                                .connect_udp(SocketAddrV4::new(CLIENT, 9001), UdpOptions::default())
                                .await?;
                            socket.send(b"live").await?;
                            let mut bytes = [0; 4];
                            let mut receive = Box::pin(socket.recv(&mut bytes));
                            poll_fn(|cx| {
                                ensure_poll_pending(receive.as_mut().poll(cx));
                                Poll::Ready(())
                            })
                            .await;
                            ready.try_send(socket.local_addr())?;
                            ensure!(
                                receive.await.unwrap_err().kind() == io::ErrorKind::BrokenPipe,
                                "UDP worker failure looked like an empty datagram"
                            );
                            Ok::<_, anyhow::Error>(())
                        })
                    });
                    let local = received.recv_timeout(Duration::from_secs(3))?;
                    let mut buffer = [0; 4];
                    let (length, source) = linux.recv_from(&mut buffer)?;
                    ensure!(
                        length == 4 && &buffer == b"live" && source == SocketAddr::V4(local),
                        "missing live UDP traffic before shutdown"
                    );
                    shutdown.request();
                    application.join().map_err(|panic| {
                        anyhow::anyhow!("UDP bridge application panicked: {panic:?}")
                    })??;
                    Ok(())
                })
            },
        )?;
        ensure!(
            multi_queue::tcp_program_id(network)?.is_none(),
            "UDP bridge shutdown left XDP attached"
        );
        Ok(())
    })
}

fn run_external(
    shutdown: ShutdownHandle,
    application: impl Future<Output = Result<()>>,
) -> Result<()> {
    let runtime = runtime()?;
    let result = runtime.block_on(async {
        tokio::select! {
            biased;
            result = tokio::time::timeout(Duration::from_secs(12), application) => {
                result.context("external bridge application deadline")?
            },
            () = shutdown.cancelled() => Err(anyhow::anyhow!(
                "XdpApp stopped before the external application finished"
            )),
        }
    });
    drop(runtime);
    result
}

async fn echo(mut stream: BridgeTcpStream) -> Result<()> {
    let mut bytes = 0;
    let mut buffer = [0; 4096];
    loop {
        let length = stream.read(&mut buffer).await?;
        if length == 0 {
            break;
        }
        stream.write_all(&buffer[..length]).await?;
        stream.flush().await?;
        bytes += length;
    }
    stream.close().await?;
    ensure!(bytes == MIB, "incomplete bridged echo: {bytes}");
    Ok(())
}

#[test]
fn multiqueue_listener_serves_send_streams_on_external_tokio_runtime() -> Result<()> {
    multi_queue_tcp_topology(|network| {
        let steering = TcpSteering::new(&[(47000, 0), (47001, 1)])?;
        let bridge = TcpBridge::new([0, 1])?;
        let workers = bridge.clone();
        let app = XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24))
            .queues([1, 0])
            .mode(XdpMode::Native);
        network.with_app(
            app,
            move |worker| {
                let bridge = workers.clone();
                async move { bridge.run(worker).await }
            },
            |shutdown| {
                thread::scope(|scope| {
                    let (ready, received) = mpsc::sync_channel(1);
                    let peers = scope.spawn(move || -> Result<()> {
                        received.recv_timeout(Duration::from_secs(3))?;
                        thread::scope(|scope| {
                            let peers: Vec<_> = [47000, 47001]
                                .into_iter()
                                .map(|port| {
                                    scope.spawn(move || {
                                        let data: Vec<_> = (0..MIB)
                                            .map(|offset| offset as u8 ^ port as u8)
                                            .collect();
                                        peer::transfer_stream(
                                            peer::connect_from(port)?,
                                            &data,
                                            4096,
                                            false,
                                        )
                                    })
                                })
                                .collect();
                            for peer in peers {
                                peer.join().map_err(|panic| {
                                    anyhow::anyhow!("Linux bridge peer panicked: {panic:?}")
                                })??;
                            }
                            Ok(())
                        })
                    });
                    let application = run_external(shutdown.clone(), async {
                        let mut listener = bridge.listen(8000, 2, TcpOptions::default()).await?;
                        ready.try_send(())?;
                        let mut tasks = tokio::task::JoinSet::new();
                        let mut queues = Vec::new();
                        for _ in 0..2 {
                            let stream = listener.accept().await?;
                            queues.push(stream.queue_id());
                            ensure!(
                                stream.local_addr() == SocketAddrV4::new(SERVER, 8000),
                                "bridge local address mismatch"
                            );
                            tasks.spawn(echo(stream));
                        }
                        // Existing streams must survive listener cancellation.
                        drop(listener);
                        while let Some(task) = tasks.join_next().await {
                            task??;
                        }
                        queues.sort();
                        ensure!(
                            queues == [0, 1],
                            "missing bridge listener queue: {queues:?}"
                        );
                        Ok::<_, anyhow::Error>(())
                    });
                    let peer_result = peers.join().map_err(|panic| {
                        anyhow::anyhow!("Linux bridge controller panicked: {panic:?}")
                    })?;
                    application?;
                    peer_result?;
                    ensure!(
                        !shutdown.is_requested(),
                        "XdpApp stopped before external runtime cleanup"
                    );
                    shutdown.request();
                    Ok(())
                })
            },
        )?;
        ensure!(
            steering.packets()?.iter().all(|count| *count > 0),
            "missing bridge queue traffic"
        );
        ensure!(
            multi_queue::tcp_program_id(network)?.is_none(),
            "bridge listener left XDP attached"
        );
        Ok(())
    })
}

#[test]
fn rss_bridge_clients_preserve_worker_ports_and_read_after_half_close() -> Result<()> {
    multi_queue_tcp_topology(|network| {
        let key = [
            0x6d, 0x5a, 0x56, 0xda, 0x25, 0x5b, 0x0e, 0xc2, 0x41, 0x67, 0x25, 0x3d, 0x43, 0, 0,
            0x02,
        ];
        let table = [1, 0, 0, 1];
        let remote = SocketAddrV4::new(CLIENT, 8001);
        let flows: Vec<_> = (49152..49184)
            .map(|port| {
                let queue = multi_queue::reference_reply_queue(
                    &key,
                    &table,
                    SocketAddrV4::new(SERVER, port),
                    remote,
                )?;
                Ok((port, queue as usize))
            })
            .collect::<Result<_>>()?;
        let steering = TcpSteering::for_active_opens(8001, &flows)?;
        let linux = LinuxListener::bind(remote)?;
        linux.set_nonblocking(true)?;
        let bridge = TcpBridge::new([0, 1])?;
        let workers = bridge.clone();
        let app = XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24))
            .queues([0, 1])
            .mode(XdpMode::Native)
            .tcp_active_open_rss(RssConfig::from_verified_parameters(
                key.to_vec(),
                table.to_vec(),
            )?);
        network.with_app(
            app,
            move |worker| {
                let bridge = workers.clone();
                async move { bridge.run(worker).await }
            },
            |shutdown| {
                thread::scope(|scope| {
                    let peers = scope.spawn(move || -> Result<()> {
                        let deadline = Instant::now() + Duration::from_secs(8);
                        let mut peers = Vec::new();
                        while peers.len() < 4 {
                            match linux.accept() {
                                Ok((stream, _)) => peers
                                    .push(scope.spawn(|| peer::echo_linux_stream(stream, false))),
                                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                                    ensure!(
                                        Instant::now() < deadline,
                                        "bridge Linux accept deadline"
                                    );
                                    thread::sleep(Duration::from_millis(1));
                                }
                                Err(error) => return Err(error.into()),
                            }
                        }
                        for peer in peers {
                            peer.join().map_err(|panic| {
                                anyhow::anyhow!("Linux bridge server panicked: {panic:?}")
                            })??;
                        }
                        Ok(())
                    });
                    let application = run_external(shutdown.clone(), async {
                        let mut tasks = tokio::task::JoinSet::new();
                        for _ in 0..4 {
                            let bridge = bridge.clone();
                            tasks.spawn(async move {
                                let stream = bridge.connect(remote, TcpOptions::default()).await?;
                                let local = stream.local_addr();
                                let queue = stream.queue_id();
                                ensure!(stream.peer_addr() == remote, "bridge peer mismatch");
                                let payload: Vec<_> = (0..MIB)
                                    .map(|offset| (offset as u8).wrapping_mul(31) ^ 0xa5)
                                    .collect();
                                let (mut read, mut write) = stream.split();
                                let sending = async {
                                    write.write_all(&payload).await?;
                                    write.flush().await?;
                                    write.close().await?;
                                    Ok::<(), anyhow::Error>(())
                                };
                                let receiving = async {
                                    let mut echo = Vec::new();
                                    read.read_to_end(&mut echo).await?;
                                    ensure!(echo == payload, "bridge client payload mismatch");
                                    Ok::<(), anyhow::Error>(())
                                };
                                tokio::try_join!(sending, receiving)?;
                                Ok::<_, anyhow::Error>((local, queue))
                            });
                        }
                        let mut ports = std::collections::BTreeSet::new();
                        let mut queues = Vec::new();
                        while let Some(task) = tasks.join_next().await {
                            let (local, queue) = task??;
                            ensure!(ports.insert(local.port()), "duplicate bridge source port");
                            ensure!(
                                multi_queue::reference_reply_queue(&key, &table, local, remote)?
                                    == queue,
                                "bridge allocated port for wrong worker"
                            );
                            queues.push(queue);
                        }
                        queues.sort();
                        ensure!(
                            queues == [0, 0, 1, 1],
                            "unbalanced bridge clients: {queues:?}"
                        );
                        Ok::<_, anyhow::Error>(())
                    });
                    let peer_result = peers.join().map_err(|panic| {
                        anyhow::anyhow!("Linux bridge controller panicked: {panic:?}")
                    })?;
                    application?;
                    peer_result?;
                    ensure!(
                        !shutdown.is_requested(),
                        "XdpApp stopped before external runtime cleanup"
                    );
                    shutdown.request();
                    Ok(())
                })
            },
        )?;
        let counts = steering.packets()?;
        for queue in [0, 1] {
            ensure!(
                flows
                    .iter()
                    .zip(&counts)
                    .any(|((_, owner), count)| *owner == queue && *count > 0),
                "missing bridge RSS traffic on queue {queue}"
            );
        }
        ensure!(
            multi_queue::tcp_program_id(network)?.is_none(),
            "bridge client left XDP attached"
        );
        Ok(())
    })
}

#[test]
fn worker_shutdown_wakes_pending_bridge_stream_and_listener_without_eof() -> Result<()> {
    multi_queue_tcp_topology(|network| {
        let _steering = TcpSteering::new(&[(47000, 0)])?;
        let bridge = TcpBridge::new([0, 1])?;
        let workers = bridge.clone();
        network.with_app(
            XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24))
                .queues([0, 1])
                .mode(XdpMode::Native),
            move |worker| {
                let bridge = workers.clone();
                async move { bridge.run(worker).await }
            },
            |shutdown| {
                thread::scope(|scope| {
                    let (ready, received) = mpsc::sync_channel(1);
                    let application = scope.spawn(move || {
                        runtime()?.block_on(async {
                            let mut listener =
                                bridge.listen(8000, 1, TcpOptions::default()).await?;
                            ready.try_send(false)?;
                            let mut stream = listener.accept().await?;
                            let mut buffer = [0; 4];
                            stream.read_exact(&mut buffer).await?;
                            ensure!(&buffer == b"live", "missing bridge traffic before shutdown");
                            stream.write_all(b"live").await?;
                            stream.flush().await?;
                            poll_fn(|cx| {
                                ensure_poll_pending(
                                    Pin::new(&mut stream).poll_read(cx, &mut buffer),
                                );
                                Poll::Ready(())
                            })
                            .await;
                            let mut accept = Box::pin(listener.accept());
                            poll_fn(|cx| {
                                ensure_poll_pending(accept.as_mut().poll(cx));
                                Poll::Ready(())
                            })
                            .await;
                            ready.try_send(true)?;
                            let (read, accepted) = tokio::join!(stream.read(&mut buffer), accept);
                            ensure!(
                                read.unwrap_err().kind() == io::ErrorKind::BrokenPipe,
                                "bridge failure was reported as EOF"
                            );
                            ensure!(
                                accepted
                                    .err()
                                    .context("accept unexpectedly succeeded")?
                                    .kind()
                                    == io::ErrorKind::BrokenPipe,
                                "bridge listener did not report worker shutdown"
                            );
                            ensure!(
                                bridge.wait_ready().await.is_err(),
                                "stopped bridge remained ready"
                            );
                            Ok::<_, anyhow::Error>(())
                        })
                    });
                    ensure!(
                        !received.recv_timeout(Duration::from_secs(3))?,
                        "missing bridge listener readiness"
                    );
                    let mut peer = peer::connect_from(47000)?;
                    peer.write_all(b"live")?;
                    let mut echoed = [0; 4];
                    peer.read_exact(&mut echoed)?;
                    ensure!(&echoed == b"live", "bridge shutdown echo mismatch");
                    ensure!(
                        received.recv_timeout(Duration::from_secs(3))?,
                        "bridge I/O did not become pending"
                    );
                    shutdown.request();
                    application.join().map_err(|panic| {
                        anyhow::anyhow!("bridge shutdown app panicked: {panic:?}")
                    })??;
                    Ok(())
                })
            },
        )?;
        ensure!(
            multi_queue::tcp_program_id(network)?.is_none(),
            "bridge shutdown left XDP attached"
        );
        Ok(())
    })
}

fn ensure_poll_pending<T>(result: Poll<T>) {
    assert!(
        result.is_pending(),
        "bridge operation must be pending before shutdown"
    );
}
