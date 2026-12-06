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
use xdp_net_http::{ClientConfig, ConnectionPool, HttpVersion, PoolConfig, XdpHttpClient};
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

pub(super) fn payload(length: usize) -> Bytes {
    (0..length)
        .map(|offset| (offset as u8).wrapping_mul(31) ^ 0xa5)
        .collect::<Vec<_>>()
        .into()
}

pub(super) async fn response_bytes<B>(response: Response<B>) -> Result<Bytes>
where
    B: hyper::body::Body<Data = Bytes>,
    B::Error: Into<xdp_net_http::BoxError>,
{
    ensure!(
        response.status().is_success(),
        "HTTP peer returned {}",
        response.status()
    );
    Ok(response
        .into_body()
        .collect()
        .await
        .map_err(|error| anyhow::Error::from_boxed(error.into()))?
        .to_bytes())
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

fn pool_request(port: u16, path: &str, length: usize) -> Result<Request<Full<Bytes>>> {
    Ok(Request::post(format!("http://192.0.2.1:{port}{path}")).body(Full::new(payload(length)))?)
}

fn peer_port<B>(response: &Response<B>) -> Result<u16> {
    Ok(response
        .headers()
        .get("x-peer-port")
        .context("missing peer port")?
        .to_str()?
        .parse()?)
}

pub(super) async fn wait_sockets(
    reactor: &xdp_net::runtime::ReactorHandle,
    expected: usize,
) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(3), async {
        while reactor.socket_count() != expected {
            tokio::task::yield_now().await;
        }
    })
    .await
    .with_context(|| format!("pool cleanup did not reach {expected} sockets"))
}

fn pool_listeners() -> Result<[LinuxListener; 2]> {
    let listeners = [
        LinuxListener::bind((CLIENT, 8001))?,
        LinuxListener::bind((CLIENT, 8002))?,
    ];
    for listener in &listeners {
        listener.set_nonblocking(true)?;
    }
    Ok(listeners)
}

fn serve_pool_http1(
    listeners: [LinuxListener; 2],
    mut done: watch::Receiver<bool>,
    failures: Arc<AtomicUsize>,
) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(10), async {
            let [first, second] = listeners;
            let first = tokio::net::TcpListener::from_std(first)?;
            let second = tokio::net::TcpListener::from_std(second)?;
            let mut tasks = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    result = done.changed() => {
                        result.context("pool application stopped without completion")?;
                        if *done.borrow() { break; }
                    }
                    accepted = async {
                        tokio::select! {
                            accepted = first.accept() => accepted,
                            accepted = second.accept() => accepted,
                        }
                    } => {
                        let (stream, peer) = accepted?;
                        let failures = failures.clone();
                        tasks.spawn(async move {
                            let failed = Arc::new(AtomicBool::new(false));
                            let service_failed = failed.clone();
                            let service = hyper::service::service_fn(move |request: Request<hyper::body::Incoming>| {
                                let (failed, failures) = (service_failed.clone(), failures.clone());
                                async move {
                                    let close = request.uri().path() == "/close";
                                    let fail = request.uri().path() == "/fail";
                                    let bytes = request.into_body().collect().await?.to_bytes();
                                    if fail {
                                        failures.fetch_add(1, Ordering::SeqCst);
                                        failed.store(true, Ordering::Release);
                                        anyhow::bail!("deliberate failure after dispatch");
                                    }
                                    let mut response = Response::builder().header("x-peer-port", peer.port().to_string());
                                    if close { response = response.header("Connection", "close"); }
                                    Ok::<_, anyhow::Error>(response.body(Full::new(bytes))?)
                                }
                            });
                            let result = hyper::server::conn::http1::Builder::new()
                                .serve_connection(TokioIo::new(stream), service).await;
                            if failed.load(Ordering::Acquire) {
                                let error = result.err().context("deliberate service failure was not returned")?;
                                ensure!(error.is_user(), "unexpected pool peer error: {error}");
                            } else {
                                result?;
                            }
                            Ok::<_, anyhow::Error>(())
                        });
                    }
                    result = tasks.join_next(), if !tasks.is_empty() => {
                        result.context("missing HTTP pool peer task")?.context("HTTP pool peer panicked")??;
                    }
                }
            }
            while let Some(result) = tasks.join_next().await {
                result.context("HTTP pool peer panicked")??;
            }
            Ok::<_, anyhow::Error>(())
        }).await.context("HTTP pool peer deadline")?
    })
}

#[test]
fn pool_http1_limits_origins_closed_connections_and_native_exhaustion() -> Result<()> {
    topology(false, |network| {
        let listeners = pool_listeners()?;
        let (done, completion) = watch::channel(false);
        let failures = Arc::new(AtomicUsize::new(0));
        let observed = failures.clone();
        network.with_app(
            XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24)),
            move |worker| {
                let done = done.clone();
                let observed = observed.clone();
                async move {
                    let pool = ConnectionPool::with_config(
                        worker.reactor.clone(),
                        ClientConfig::default(),
                        PoolConfig {
                            idle_timeout: None,
                            max_idle_per_host: 1,
                        },
                    )?;
                    let first = pool.request(pool_request(8001, "/echo", MIB)?).await?;
                    let first_port = peer_port(&first)?;
                    let second = pool.request(pool_request(8001, "/echo", 64)?).await?;
                    let second_port = peer_port(&second)?;
                    ensure!(
                        first_port != second_port,
                        "HTTP/1 reused an unread response connection"
                    );
                    ensure!(
                        response_bytes(second).await? == payload(64),
                        "second pooled body mismatch"
                    );
                    ensure!(
                        response_bytes(first).await? == payload(MIB),
                        "first pooled body mismatch"
                    );
                    wait_sockets(&worker.reactor, 1).await?;
                    let response = pool.request(pool_request(8001, "/echo", 64)?).await?;
                    ensure!(
                        peer_port(&response)? == second_port,
                        "idle limit retained the wrong connection"
                    );
                    response_bytes(response).await?;
                    response_bytes(pool.request(pool_request(8002, "/echo", 64)?).await?).await?;
                    let response = pool.request(pool_request(8001, "/echo", 64)?).await?;
                    ensure!(
                        peer_port(&response)? == second_port,
                        "another origin evicted an idle connection"
                    );
                    response_bytes(response).await?;
                    wait_sockets(&worker.reactor, 2).await?;
                    let full =
                        TcpListener::bind(&worker.reactor, 9000, 126, TcpOptions::default())?;
                    let result = tokio::time::timeout(
                        Duration::from_millis(100),
                        pool.request(pool_request(8003, "/echo", 64)?),
                    )
                    .await
                    .context("pool waited for native capacity")?;
                    ensure!(
                        matches!(result, Err(xdp_net_http::Error::Connect(error))
                        if error.kind() == std::io::ErrorKind::OutOfMemory),
                        "pool did not return the native socket-limit error"
                    );
                    drop(full);
                    wait_sockets(&worker.reactor, 2).await?;
                    let closed = pool.request(pool_request(8001, "/close", 64)?).await?;
                    ensure!(
                        peer_port(&closed)? == second_port,
                        "capacity failure removed a reusable connection"
                    );
                    response_bytes(closed).await?;
                    wait_sockets(&worker.reactor, 1).await?;
                    let replacement = pool.request(pool_request(8001, "/echo", 64)?).await?;
                    ensure!(
                        peer_port(&replacement)? != second_port,
                        "closed connection was reused"
                    );
                    response_bytes(replacement).await?;
                    ensure!(
                        matches!(
                            pool.request(pool_request(8001, "/fail", 64)?).await,
                            Err(xdp_net_http::Error::Http(_))
                        ),
                        "failure after dispatch was not returned"
                    );
                    ensure!(
                        observed.load(Ordering::SeqCst) == 1,
                        "failed request was replayed"
                    );
                    wait_sockets(&worker.reactor, 1).await?;
                    pool.clear();
                    drop(pool);
                    wait_sockets(&worker.reactor, 0).await?;
                    let disabled = ConnectionPool::with_config(
                        worker.reactor.clone(),
                        ClientConfig::default(),
                        PoolConfig {
                            max_idle_per_host: 0,
                            ..PoolConfig::default()
                        },
                    )?;
                    let first = disabled.request(pool_request(8001, "/echo", 64)?).await?;
                    let first_port = peer_port(&first)?;
                    response_bytes(first).await?;
                    wait_sockets(&worker.reactor, 0).await?;
                    let second = disabled.request(pool_request(8001, "/echo", 64)?).await?;
                    ensure!(
                        peer_port(&second)? != first_port,
                        "zero idle limit did not disable pooling"
                    );
                    response_bytes(second).await?;
                    wait_sockets(&worker.reactor, 0).await?;
                    done.send(true)?;
                    Ok(())
                }
            },
            |_| serve_pool_http1(listeners, completion, failures),
        )
    })
}

#[test]
fn pool_http1_idle_expiry_clear_and_drop_preserve_active_bodies() -> Result<()> {
    topology(false, |network| {
        let listeners = pool_listeners()?;
        let (done, completion) = watch::channel(false);
        network.with_app(
            XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24)),
            move |worker| {
                let done = done.clone();
                async move {
                    let pool = ConnectionPool::with_config(
                        worker.reactor.clone(),
                        ClientConfig::default(),
                        PoolConfig {
                            idle_timeout: Some(Duration::from_millis(40)),
                            ..PoolConfig::default()
                        },
                    )?;
                    let held = pool.request(pool_request(8001, "/echo", MIB)?).await?;
                    let first_port = peer_port(&held)?;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    ensure!(
                        worker.reactor.socket_count() == 1,
                        "idle timer expired an active body"
                    );
                    ensure!(
                        response_bytes(held).await? == payload(MIB),
                        "held body was truncated"
                    );
                    wait_sockets(&worker.reactor, 0).await?;
                    let response = pool.request(pool_request(8001, "/echo", MIB)?).await?;
                    ensure!(
                        peer_port(&response)? != first_port,
                        "expired connection was reused"
                    );
                    pool.clear();
                    ensure!(
                        response_bytes(response).await? == payload(MIB),
                        "clear cancelled an active body"
                    );
                    wait_sockets(&worker.reactor, 0).await?;
                    let clone = pool.clone();
                    let response = pool.request(pool_request(8001, "/echo", 64)?).await?;
                    let port = peer_port(&response)?;
                    response_bytes(response).await?;
                    let response = clone.request(pool_request(8001, "/echo", 64)?).await?;
                    ensure!(
                        peer_port(&response)? == port,
                        "pool clones did not share the cache"
                    );
                    drop(pool);
                    drop(clone);
                    ensure!(
                        response_bytes(response).await? == payload(64),
                        "pool drop cancelled an active body"
                    );
                    wait_sockets(&worker.reactor, 0).await?;
                    done.send(true)?;
                    Ok(())
                }
            },
            |_| serve_pool_http1(listeners, completion, Arc::new(AtomicUsize::new(0))),
        )
    })
}

#[test]
fn pool_http2_deduplicates_dials_and_preserves_active_streams() -> Result<()> {
    topology(false, |network| {
        let listener = LinuxListener::bind((CLIENT, 8001))?;
        listener.set_nonblocking(true)?;
        let (started, start) = watch::channel(false);
        let cancelled = Arc::new(AtomicBool::new(false));
        let observed = cancelled.clone();
        let (release_upload, upload_gate) = watch::channel(false);
        let (upload_complete, upload_done) = watch::channel(false);
        network.with_app(
            XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24)),
            move |worker| {
                let mut start = start.clone();
                let cancelled = observed.clone();
                let release_upload = release_upload.clone();
                let upload_gate = upload_gate.clone();
                let mut upload_done = upload_done.clone();
                async move {
                    let pool = ConnectionPool::with_config(worker.reactor.clone(),
                        ClientConfig { http_version: HttpVersion::Http2, ..ClientConfig::default() },
                        PoolConfig { idle_timeout: Some(Duration::from_millis(40)), ..PoolConfig::default() })?;
                    let first = pool.request(Request::post("http://192.0.2.1:8001/large").body(local_body(MIB))?);
                    let second = pool.request(Request::post("http://192.0.2.1:8001/small").body(local_body(65536))?);
                    let (first, second) = tokio::try_join!(first, second)?;
                    let port = peer_port(&first)?;
                    ensure!(peer_port(&second)? == port, "concurrent HTTP/2 first requests dialled twice");
                    ensure!(response_bytes(second).await? == payload(65536), "pooled HTTP/2 small body mismatch");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    let followup = pool.request(pool_request(8001, "/followup", 32)?).await?;
                    ensure!(peer_port(&followup)? == port, "HTTP/2 idle expiry ignored an active body");
                    ensure!(response_bytes(followup).await? == payload(32), "pooled HTTP/2 followup mismatch");
                    let mut pending = Box::pin(pool.request(
                        Request::get("http://192.0.2.1:8001/cancel").body(Empty::<Bytes>::new())?));
                    tokio::select! {
                        result = start.wait_for(|started| *started) => { result?; }
                        result = &mut pending => {
                            match result {
                                Ok(_) => anyhow::bail!("cancelled HTTP/2 request unexpectedly completed"),
                                Err(error) => return Err(error.into()),
                            }
                        }
                    }
                    drop(pending);
                    tokio::time::timeout(Duration::from_secs(3), async {
                        while !cancelled.load(Ordering::Acquire) { tokio::task::yield_now().await; }
                    }).await.context("pooled HTTP/2 cancellation deadline")?;
                    ensure!(response_bytes(first).await? == payload(16), "cancellation damaged another stream");
                    let upload = StreamBody::new(futures_util::stream::unfold(
                        (0, upload_gate), |(offset, mut gate)| async move {
                            if offset == 32 { return None; }
                            if offset == 16 {
                                gate.wait_for(|released| *released).await.expect("upload gate dropped");
                            }
                            let end = offset + 16;
                            Some((Ok::<_, Infallible>(Frame::data(payload(32).slice(offset..end))), (end, gate)))
                        },
                    ));
                    let early = pool.request(Request::post("http://192.0.2.1:8001/early").body(upload)?).await?;
                    ensure!(response_bytes(early).await? == payload(16), "early response body mismatch");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    let followup = pool.request(pool_request(8001, "/followup", 32)?).await?;
                    ensure!(peer_port(&followup)? == port, "completed response allowed an active upload to expire");
                    response_bytes(followup).await?;
                    let held = pool.request(pool_request(8001, "/hold", MIB)?).await?;
                    ensure!(peer_port(&held)? == port, "cancellation retired the HTTP/2 connection");
                    pool.clear();
                    drop(pool);
                    ensure!(response_bytes(held).await? == payload(MIB), "clear/drop cancelled a live HTTP/2 body");
                    release_upload.send(true)?;
                    tokio::time::timeout(Duration::from_secs(3), upload_done.wait_for(|done| *done))
                        .await.context("late HTTP/2 upload completion deadline")??;
                    wait_sockets(&worker.reactor, 0).await?;
                    Ok(())
                }
            },
            |_| {
                let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
                runtime.block_on(async {
                    tokio::time::timeout(Duration::from_secs(10), async {
                        let listener = tokio::net::TcpListener::from_std(listener)?;
                        let (stream, peer) = listener.accept().await?;
                        let barrier = Arc::new(tokio::sync::Barrier::new(2));
                        let uploads = Arc::new(std::sync::Mutex::new(Vec::new()));
                        let handler_uploads = uploads.clone();
                        let service = hyper::service::service_fn(move |request: Request<hyper::body::Incoming>| {
                            let (barrier, started, cancelled) = (barrier.clone(), started.clone(), cancelled.clone());
                            let (uploaded, uploads) = (upload_complete.clone(), handler_uploads.clone());
                            async move {
                                if request.uri().path() == "/cancel" {
                                    let _cancelled = MarkCancelled(cancelled);
                                    started.send(true)?;
                                    return std::future::pending::<Result<Response<Full<Bytes>>>>().await;
                                }
                                if request.uri().path() == "/early" {
                                    let body = request.into_body();
                                    let task = tokio::spawn(async move {
                                        let bytes = body.collect().await?.to_bytes();
                                        ensure!(bytes == payload(32), "late upload body mismatch");
                                        uploaded.send(true)?;
                                        Ok::<_, anyhow::Error>(())
                                    });
                                    uploads.lock().expect("upload registry poisoned").push(task);
                                    return Ok(Response::builder().header("x-peer-port", peer.port().to_string())
                                        .body(Full::new(payload(16)))?);
                                }
                                let path = request.uri().path().to_owned();
                                let length = match path.as_str() {
                                    "/large" | "/hold" => MIB,
                                    "/small" => 65536,
                                    "/followup" => 32,
                                    path => anyhow::bail!("unexpected pool path: {path}"),
                                };
                                let bytes = request.into_body().collect().await?.to_bytes();
                                ensure!(bytes == payload(length), "Linux pooled HTTP/2 request body mismatch");
                                if path == "/large" || path == "/small" { barrier.wait().await; }
                                let bytes = if path == "/large" { payload(16) } else { bytes };
                                Ok(Response::builder().header("x-peer-port", peer.port().to_string())
                                    .body(Full::new(bytes))?)
                            }
                        });
                        hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                            .serve_connection(TokioIo::new(stream), service).await?;
                        let uploads = std::mem::take(&mut *uploads.lock().expect("upload registry poisoned"));
                        for upload in uploads {
                            upload.await.context("upload reader panicked")??;
                        }
                        Ok::<_, anyhow::Error>(())
                    }).await.context("Linux pooled HTTP/2 server deadline")?
                })
            },
        )
    })
}
