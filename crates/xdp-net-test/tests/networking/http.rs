use std::{
    io::BufReader,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc::{self, TryRecvError},
    },
    thread,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use axum::{Router, body::Bytes, extract::DefaultBodyLimit, routing::post};
use smoltcp::wire::Ipv4Cidr;
use tokio::sync::watch;
use xdp_net::{XdpApp, tcp::TcpListener, tcp::TcpOptions};
use xdp_net_test::{
    MIB, Mode, SERVER, Server, capture, http::exchange, multi_queue, peer, topology,
};

#[test]
fn keep_alive_large_body_and_backpressure() -> Result<()> {
    topology(false, |network| {
        let mut server = Server::start(network, Mode::Http)?;
        let stream = peer::connect()?;
        capture::option(&stream, libc::SOL_SOCKET, libc::SO_RCVBUF, &4096i32)?;
        let mut stream = BufReader::new(stream);
        exchange(&mut stream, b"HTTP over AF_XDP", false, false)?;
        exchange(&mut stream, b"", false, false)?;
        let body: Vec<_> = (0..MIB).map(|offset| offset as u8).collect();
        exchange(&mut stream, &body, true, true)?;
        let report = server.finish()?;
        ensure!(
            report.accepted == 1 && report.closed == 1 && report.resets == 0,
            "HTTP keep-alive connection accounting mismatch: {report:?}"
        );
        network.capture().wait(|stats| stats.zero_windows > 0)?;
        Ok(())
    })
}

#[test]
fn concurrent_requests() -> Result<()> {
    topology(false, |network| {
        let mut server = Server::start(network, Mode::Http)?;
        thread::scope(|scope| -> Result<()> {
            let clients: Vec<_> = (0..8)
                .map(|index| {
                    scope.spawn(move || {
                        let mut stream = BufReader::new(peer::connect()?);
                        exchange(&mut stream, &vec![index; 65536], true, false)
                    })
                })
                .collect();
            let mut errors = Vec::new();
            for client in clients {
                let result = client
                    .join()
                    .map_err(|panic| anyhow::anyhow!("HTTP client panicked: {panic:?}"))?;
                if let Err(error) = result {
                    errors.push(error);
                }
            }
            ensure!(
                errors.is_empty(),
                "concurrent HTTP clients failed: {errors:?}"
            );
            Ok(())
        })?;
        let report = server.finish()?;
        ensure!(
            report.accepted == 8 && report.closed == 8 && report.resets == 0,
            "HTTP concurrent connection accounting mismatch: {report:?}"
        );
        network.capture().wait(|stats| stats.tcp_packets > 0)?;
        Ok(())
    })
}

#[test]
fn axum_routes_keep_alive_half_close_and_graceful_drain() -> Result<()> {
    topology(false, |network| {
        let (ready, ready_receiver) = mpsc::sync_channel(1);
        let (started, started_receiver) = mpsc::sync_channel(1);
        let (stopping, stopping_receiver) = mpsc::sync_channel(1);
        let (drained, drained_receiver) = mpsc::sync_channel(1);
        let (stop, shutdown) = watch::channel(false);
        let (release, gate) = watch::channel(false);
        let requests = Arc::new(AtomicUsize::new(0));
        let app = XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24));
        network.with_app(
            app,
            move |worker| {
                let (ready, started, stopping, drained) = (
                    ready.clone(),
                    started.clone(),
                    stopping.clone(),
                    drained.clone(),
                );
                let mut shutdown = shutdown.clone();
                let gate = gate.clone();
                let requests = requests.clone();
                async move {
                    let listener =
                        TcpListener::bind(&worker.reactor, 8000, 1, TcpOptions::default())?;
                    let handler_requests = requests.clone();
                    let router = Router::new()
                        .route(
                            "/echo",
                            post(move |bytes: Bytes| {
                                let started = started.clone();
                                let mut gate = gate.clone();
                                let requests = handler_requests.clone();
                                async move {
                                    requests.fetch_add(1, Ordering::Relaxed);
                                    if bytes.len() == MIB {
                                        started.try_send(()).expect("request observer dropped");
                                        gate.wait_for(|released| *released)
                                            .await
                                            .expect("response gate dropped");
                                    }
                                    bytes
                                }
                            }),
                        )
                        .layer(DefaultBodyLimit::max(MIB));
                    let incoming =
                        futures_util::stream::try_unfold(listener, |mut listener| async move {
                            let stream = listener.accept().await?;
                            Ok::<_, std::io::Error>(Some((stream, listener)))
                        });
                    ready.try_send(())?;
                    http_local::axum::serve(incoming, router)
                        .http1_half_close(true)
                        .with_graceful_shutdown(async move {
                            shutdown
                                .wait_for(|stopped| *stopped)
                                .await
                                .expect("HTTP shutdown sender dropped");
                            stopping.try_send(()).expect("shutdown observer dropped");
                        })
                        .await
                        .context("axum HTTP/1.1 server")?;
                    tokio::time::timeout(Duration::from_secs(3), async {
                        while worker.reactor.socket_count() != 0 {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .context("axum native socket cleanup deadline")?;
                    ensure!(
                        requests.load(Ordering::Relaxed) == 3,
                        "axum did not handle every keep-alive request"
                    );
                    drained.try_send(())?;
                    Ok(())
                }
            },
            |_| {
                ready_receiver.recv_timeout(Duration::from_secs(3))?;
                thread::scope(|scope| -> Result<()> {
                    let client = scope.spawn(|| -> Result<()> {
                        let stream = peer::connect()?;
                        capture::option(&stream, libc::SOL_SOCKET, libc::SO_RCVBUF, &4096i32)?;
                        let mut stream = BufReader::new(stream);
                        exchange(&mut stream, b"axum over AF_XDP", false, false)?;
                        exchange(&mut stream, b"", false, false)?;
                        let body: Vec<_> = (0..MIB).map(|offset| offset as u8).collect();
                        exchange(&mut stream, &body, true, true)
                    });
                    started_receiver.recv_timeout(Duration::from_secs(3))?;
                    stop.send(true)?;
                    stopping_receiver.recv_timeout(Duration::from_secs(3))?;
                    ensure!(
                        drained_receiver.try_recv() == Err(TryRecvError::Empty),
                        "axum finished before the active response was released"
                    );
                    release.send(true)?;
                    client
                        .join()
                        .map_err(|panic| anyhow::anyhow!("axum client panicked: {panic:?}"))??;
                    drained_receiver.recv_timeout(Duration::from_secs(3))?;
                    Ok(())
                })
            },
        )?;
        network.capture().wait(|stats| stats.zero_windows > 0)?;
        ensure!(
            multi_queue::tcp_program_id(network)?.is_none(),
            "axum left XDP attached"
        );
        Ok(())
    })
}
