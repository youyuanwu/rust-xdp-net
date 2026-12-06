use std::{
    future::{Future, poll_fn},
    io::{self, Read, Write},
    net::{SocketAddrV4, TcpListener as LinuxListener},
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
    bridge::{BridgeTcpStream, TcpBridge},
    tcp::{RssConfig, TcpOptions},
};
use xdp_net_test::{
    CLIENT, MIB, SERVER,
    multi_queue::{self, TcpSteering},
    multi_queue_tcp_topology, peer,
};

fn runtime() -> io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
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
            .rss(RssConfig::from_verified_parameters(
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
