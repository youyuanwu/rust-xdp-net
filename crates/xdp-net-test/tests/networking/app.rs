use std::{
    net::{Ipv4Addr, SocketAddrV4, TcpListener as LinuxListener},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use futures_util::io::{AsyncReadExt, AsyncWriteExt};
use smoltcp::wire::Ipv4Cidr;
use xdp_net::{
    XdpApp, XdpMode,
    tcp::{TcpListener, TcpOptions, TcpStream},
};
use xdp_net_test::{
    CLIENT, MIB, SERVER,
    multi_queue::{self, TcpSteering},
    multi_queue_tcp_topology, peer, topology,
};

const ADDRESS: Ipv4Cidr = Ipv4Cidr::new(SERVER, 24);

#[test]
fn completed_queue_zero_application_keeps_arp_alive() -> Result<()> {
    multi_queue_tcp_topology(|network| {
        let steering = TcpSteering::new(&[(47001, 1)])?;
        let app = XdpApp::new("server0", ADDRESS)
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
fn single_queue_client() -> Result<()> {
    topology(false, |network| {
        let listener = LinuxListener::bind((CLIENT, 8001))?;
        let app = XdpApp::new("server0", ADDRESS);
        network.with_app(
            app,
            |worker| async move {
                let stream = TcpStream::connect(
                    &worker.reactor,
                    SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 8001),
                    TcpOptions::default(),
                )
                .await?;
                let payload: Vec<_> = (0..MIB)
                    .map(|offset| (offset as u8).wrapping_mul(31) ^ 0xa5)
                    .collect();
                let (mut reader, mut writer) = stream.split();
                let send = async {
                    writer.write_all(&payload).await?;
                    writer.close().await?;
                    Result::<()>::Ok(())
                };
                let receive = async {
                    let mut echoed = Vec::new();
                    reader.read_to_end(&mut echoed).await?;
                    ensure!(echoed == payload, "runner client echo mismatch");
                    Result::<()>::Ok(())
                };
                tokio::try_join!(send, receive)?;
                Ok(())
            },
            |_| peer::serve_linux(listener, false),
        )?;
        network
            .capture()
            .wait(|stats| stats.arp_requests > 0 && stats.tcp_packets > 0)?;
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
