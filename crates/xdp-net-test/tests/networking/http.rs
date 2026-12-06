use std::{
    convert::Infallible,
    io::{BufReader, Read, Write},
    net::{SocketAddrV4, TcpListener as LinuxListener, TcpStream as LinuxStream},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc::{self, TryRecvError},
    },
    thread,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use axum::{Router, body::Bytes, extract::DefaultBodyLimit, routing::post};
use http_body_util::{BodyExt, Empty, Full, StreamBody};
use hyper::{Request, Response, body::Frame};
use hyper_util::rt::{TokioExecutor, TokioIo};
use smoltcp::wire::Ipv4Cidr;
use tokio::sync::watch;
use xdp_net::{XdpApp, tcp::TcpListener, tcp::TcpOptions};
use xdp_net_http::{ClientConfig, HttpVersion, XdpHttpClient};
use xdp_net_test::{
    CLIENT, MIB, Mode, SERVER, Server, capture, http::exchange, multi_queue, peer, topology,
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
                    ready.try_send(())?;
                    xdp_net_http::axum::serve(listener, router)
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

fn payload(length: usize) -> Bytes {
    (0..length)
        .map(|offset| (offset as u8).wrapping_mul(31) ^ 0xa5)
        .collect::<Vec<_>>()
        .into()
}

async fn response_bytes(response: Response<hyper::body::Incoming>) -> Result<Bytes> {
    ensure!(
        response.status().is_success(),
        "HTTP peer returned {}",
        response.status()
    );
    Ok(response.into_body().collect().await?.to_bytes())
}

fn linux_http1_exchange(
    stream: &mut BufReader<LinuxStream>,
    path: &str,
    expected: &[u8],
    close: bool,
) -> Result<()> {
    let mut header = Vec::new();
    while !header.ends_with(b"\r\n\r\n") {
        ensure!(header.len() < 8192, "HTTP request headers exceed 8 KiB");
        let mut byte = [0];
        stream.read_exact(&mut byte)?;
        header.push(byte[0]);
    }
    let header = std::str::from_utf8(&header)?;
    let mut lines = header.split("\r\n");
    ensure!(
        lines.next() == Some(format!("POST {path} HTTP/1.1").as_str()),
        "incorrect HTTP request target: {header:?}"
    );
    let (mut length, mut host) = (None, None);
    for line in lines.filter(|line| !line.is_empty()) {
        let (name, value) = line
            .split_once(':')
            .context("malformed HTTP request header")?;
        ensure!(
            !name.eq_ignore_ascii_case("transfer-encoding"),
            "unexpected chunked request"
        );
        if name.eq_ignore_ascii_case("content-length") {
            ensure!(length.is_none(), "duplicate request Content-Length");
            length = Some(value.trim().parse::<usize>()?);
        }
        if name.eq_ignore_ascii_case("host") {
            ensure!(host.is_none(), "duplicate request Host");
            host = Some(value.trim());
        }
    }
    ensure!(
        length == Some(expected.len()) || (length.is_none() && expected.is_empty()),
        "incorrect request Content-Length: {length:?}, expected {}: {header:?}",
        expected.len()
    );
    ensure!(
        host == Some("192.0.2.1:8001"),
        "incorrect request Host: {host:?}"
    );
    if expected.len() == MIB {
        thread::sleep(Duration::from_millis(250));
    }
    let mut body = vec![0; expected.len()];
    stream.read_exact(&mut body)?;
    ensure!(body == expected, "Linux HTTP peer received incorrect body");
    let connection = if close { "close" } else { "keep-alive" };
    write!(
        stream.get_mut(),
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: {connection}\r\n\r\n",
        body.len()
    )?;
    stream.get_mut().write_all(&body)?;
    Ok(())
}

#[test]
fn native_http1_client_persistent_and_one_shot_requests() -> Result<()> {
    topology(false, |network| {
        let listener = LinuxListener::bind((CLIENT, 8001))?;
        let app = XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24));
        network.with_app(
            app,
            |worker| async move {
                let remote = SocketAddrV4::new(CLIENT, 8001);
                let invalid = XdpHttpClient::with_config(
                    worker.reactor.clone(),
                    ClientConfig {
                        tcp: TcpOptions { buffer_size: 0, ..TcpOptions::default() },
                        ..ClientConfig::default()
                    },
                );
                ensure!(
                    matches!(invalid.connect(remote).await, Err(xdp_net_http::Error::Connect(error))
                        if error.kind() == std::io::ErrorKind::InvalidInput),
                    "invalid native TCP options were not returned as a connect error"
                );
                let client = XdpHttpClient::new(worker.reactor.clone());
                let invalid_request = Request::get("https://192.0.2.1:8001/")
                    .body(Empty::<Bytes>::new())?;
                ensure!(
                    matches!(client.request(invalid_request).await, Err(xdp_net_http::Error::Connect(error))
                        if error.kind() == std::io::ErrorKind::InvalidInput),
                    "HTTPS was not rejected before native dialing"
                );
                ensure!(worker.reactor.socket_count() == 0, "invalid requests allocated sockets");
                let mut connection = client.connect(remote).await?;
                for length in [MIB, 0] {
                    let body = payload(length);
                    let request = Request::post("/echo")
                        .header("Host", "192.0.2.1:8001")
                        .body(Full::new(body.clone()))?;
                    let response = connection.send_request(request).await?;
                    ensure!(response_bytes(response).await? == body, "persistent HTTP body mismatch");
                }
                drop(connection);
                let body = payload(32);
                let request = Request::post("http://192.0.2.1:8001/echo?oneshot=1")
                    .body(Full::new(body.clone()))?;
                ensure!(
                    response_bytes(client.request(request).await?).await? == body,
                    "one-shot HTTP body mismatch"
                );
                while worker.reactor.socket_count() != 0 {
                    tokio::task::yield_now().await;
                }
                Ok(())
            },
            |_| {
                let (stream, _) = listener.accept()?;
                stream.set_read_timeout(Some(Duration::from_secs(5)))?;
                stream.set_write_timeout(Some(Duration::from_secs(5)))?;
                capture::option(&stream, libc::SOL_SOCKET, libc::SO_RCVBUF, &4096i32)?;
                let mut stream = BufReader::new(stream);
                linux_http1_exchange(&mut stream, "/echo", &payload(MIB), false)?;
                linux_http1_exchange(&mut stream, "/echo", b"", false)?;
                drop(stream);
                let (stream, _) = listener.accept()?;
                stream.set_read_timeout(Some(Duration::from_secs(5)))?;
                stream.set_write_timeout(Some(Duration::from_secs(5)))?;
                linux_http1_exchange(
                    &mut BufReader::new(stream),
                    "/echo?oneshot=1",
                    &payload(32),
                    true,
                )
            },
        )?;
        network.capture().wait(|stats| stats.zero_windows > 0)?;
        Ok(())
    })
}

fn local_body(length: usize) -> impl hyper::body::Body<Data = Bytes, Error = Infallible> {
    StreamBody::new(futures_util::stream::unfold(
        (payload(length), 0, Rc::new(())),
        |(bytes, offset, local)| async move {
            if offset == bytes.len() {
                return None;
            }
            tokio::task::yield_now().await;
            let end = (offset + 4096).min(bytes.len());
            Some((
                Ok(Frame::data(bytes.slice(offset..end))),
                (bytes, end, local),
            ))
        },
    ))
}

struct MarkCancelled(Arc<AtomicBool>);

impl Drop for MarkCancelled {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[test]
fn native_http2_client_multiplexes_local_bodies_and_cancels_a_stream() -> Result<()> {
    topology(false, |network| {
        let listener = LinuxListener::bind((CLIENT, 8001))?;
        listener.set_nonblocking(true)?;
        let (started, start) = watch::channel(false);
        let cancelled = Arc::new(AtomicBool::new(false));
        let observed = cancelled.clone();
        let app = XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24));
        network.with_app(
            app,
            move |worker| {
                let mut start = start.clone();
                let cancelled = observed.clone();
                async move {
                    let client = XdpHttpClient::with_config(
                        worker.reactor.clone(),
                        ClientConfig { http_version: HttpVersion::Http2, ..ClientConfig::default() },
                    );
                    let mut connection = client.connect(SocketAddrV4::new(CLIENT, 8001)).await?;
                    ensure!(connection.version() == HttpVersion::Http2, "client did not use HTTP/2");
                    let pending = connection.send_request(
                        Request::get("http://192.0.2.1:8001/cancel").body(Empty::<Bytes>::new())?,
                    );
                    start.wait_for(|started| *started).await?;
                    drop(pending);
                    let first = connection.send_request(
                        Request::post("http://192.0.2.1:8001/large").body(local_body(MIB))?,
                    );
                    let second = connection.send_request(
                        Request::post("http://192.0.2.1:8001/small").body(local_body(65536))?,
                    );
                    let (first, second) = tokio::try_join!(first, second)?;
                    let (first, second) = tokio::try_join!(response_bytes(first), response_bytes(second))?;
                    ensure!(first == payload(MIB) && second == payload(65536), "HTTP/2 client bodies differ");
                    tokio::time::timeout(Duration::from_secs(3), async {
                        while !cancelled.load(Ordering::Acquire) {
                            tokio::task::yield_now().await;
                        }
                    }).await.context("HTTP/2 stream cancellation deadline")?;
                    drop(connection);
                    while worker.reactor.socket_count() != 0 {
                        tokio::task::yield_now().await;
                    }
                    Ok(())
                }
            },
            |_| {
                let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
                runtime.block_on(async {
                    tokio::time::timeout(Duration::from_secs(10), async {
                        let listener = tokio::net::TcpListener::from_std(listener)?;
                        let (stream, _) = listener.accept().await?;
                        let barrier = Arc::new(tokio::sync::Barrier::new(2));
                        let service = hyper::service::service_fn(move |request: Request<hyper::body::Incoming>| {
                            let barrier = barrier.clone();
                            let started = started.clone();
                            let cancelled = cancelled.clone();
                            async move {
                                ensure!(request.version() == hyper::Version::HTTP_2, "Linux peer did not receive HTTP/2");
                                if request.uri().path() == "/cancel" {
                                    let _cancelled = MarkCancelled(cancelled);
                                    started.send(true)?;
                                    return std::future::pending::<Result<Response<Full<Bytes>>>>().await;
                                }
                                let length = match request.uri().path() {
                                    "/large" => MIB,
                                    "/small" => 65536,
                                    path => anyhow::bail!("unexpected HTTP/2 request path: {path}"),
                                };
                                let bytes = request.into_body().collect().await?.to_bytes();
                                ensure!(bytes == payload(length), "Linux HTTP/2 request body mismatch");
                                barrier.wait().await;
                                Ok(Response::new(Full::new(bytes)))
                            }
                        });
                        hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                            .serve_connection(TokioIo::new(stream), service)
                            .await
                            .context("Linux HTTP/2 server")?;
                        Ok::<_, anyhow::Error>(())
                    }).await.context("Linux HTTP/2 server deadline")?
                })
            },
        )?;
        network.capture().wait(|stats| stats.tcp_packets > 0)?;
        Ok(())
    })
}

#[test]
fn axum_http2_multiplexes_streaming_responses_and_drains() -> Result<()> {
    topology(false, |network| {
        let (ready, ready_receiver) = mpsc::sync_channel(1);
        let (drained, drained_receiver) = mpsc::sync_channel(1);
        let (stop, shutdown) = watch::channel(false);
        let app = XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24));
        network.with_app(
            app,
            move |worker| {
                let (ready, drained) = (ready.clone(), drained.clone());
                let mut shutdown = shutdown.clone();
                async move {
                    let listener =
                        TcpListener::bind(&worker.reactor, 8000, 1, TcpOptions::default())?;
                    let barrier = Arc::new(tokio::sync::Barrier::new(2));
                    let router = Router::new()
                        .route(
                            "/echo",
                            post(move |bytes: Bytes| {
                                let barrier = barrier.clone();
                                async move {
                                    barrier.wait().await;
                                    axum::body::Body::from_stream(futures_util::stream::unfold(
                                        (bytes, 0),
                                        |(bytes, offset)| async move {
                                            if offset == bytes.len() {
                                                return None;
                                            }
                                            tokio::task::yield_now().await;
                                            let end = (offset + 4096).min(bytes.len());
                                            Some((
                                                Ok::<_, Infallible>(bytes.slice(offset..end)),
                                                (bytes, end),
                                            ))
                                        },
                                    ))
                                }
                            }),
                        )
                        .layer(DefaultBodyLimit::max(MIB));
                    ready.try_send(())?;
                    xdp_net_http::axum::serve(listener, router)
                        .with_graceful_shutdown(async move {
                            shutdown
                                .wait_for(|stopped| *stopped)
                                .await
                                .expect("HTTP shutdown sender dropped");
                        })
                        .await
                        .context("axum HTTP/2 server")?;
                    while worker.reactor.socket_count() != 0 {
                        tokio::task::yield_now().await;
                    }
                    drained.try_send(())?;
                    Ok(())
                }
            },
            |_| {
                ready_receiver.recv_timeout(Duration::from_secs(3))?;
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                runtime.block_on(async {
                    tokio::time::timeout(Duration::from_secs(10), async {
                        let stream = tokio::net::TcpStream::connect((SERVER, 8000)).await?;
                        let (mut sender, connection) = hyper::client::conn::http2::handshake(
                            TokioExecutor::new(),
                            TokioIo::new(stream),
                        )
                        .await?;
                        let driver = tokio::spawn(connection);
                        let first = sender.send_request(
                            Request::post("http://192.0.2.2:8000/echo")
                                .body(Full::new(payload(MIB)))?,
                        );
                        let second = sender.send_request(
                            Request::post("http://192.0.2.2:8000/echo")
                                .body(Full::new(payload(65536)))?,
                        );
                        let (first, second) = tokio::try_join!(first, second)?;
                        ensure!(
                            first.version() == hyper::Version::HTTP_2
                                && second.version() == hyper::Version::HTTP_2,
                            "server did not negotiate HTTP/2"
                        );
                        let (first, second) =
                            tokio::try_join!(response_bytes(first), response_bytes(second))?;
                        ensure!(
                            first == payload(MIB) && second == payload(65536),
                            "streaming HTTP/2 response mismatch"
                        );
                        stop.send(true)?;
                        drop(sender);
                        driver.await.context("Linux HTTP/2 driver panicked")??;
                        Ok::<_, anyhow::Error>(())
                    })
                    .await
                    .context("Linux HTTP/2 client deadline")?
                })?;
                drop(runtime);
                drained_receiver.recv_timeout(Duration::from_secs(3))?;
                Ok(())
            },
        )?;
        network.capture().wait(|stats| stats.tcp_packets > 0)?;
        ensure!(
            multi_queue::tcp_program_id(network)?.is_none(),
            "HTTP/2 left XDP attached"
        );
        Ok(())
    })
}
