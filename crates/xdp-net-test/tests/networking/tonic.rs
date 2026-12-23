#[path = "../../../xdp-net-tonic/examples/support/xdp.echo.rs"]
mod protocol;

use std::{
    cell::Cell,
    future::Future,
    io,
    net::TcpListener as LinuxListener,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc::{self, TryRecvError},
    },
    task::{Context as TaskContext, Poll},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use bytes::{Bytes, BytesMut};
use futures_util::{Stream, stream};
use hyper_util::rt::TokioIo;
use openssl::ssl::{NameType, Ssl, SslAcceptor, SslConnector};
use protocol::{
    Packet,
    echo_client::EchoClient,
    echo_server::{Echo, EchoServer},
};
use smoltcp::wire::Ipv4Cidr;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::watch,
};
use tokio_openssl::SslStream;
use tonic::{Request, Response, Status, Streaming, transport::Endpoint};
use xdp_net::{
    PollMode, XdpApp,
    bridge::XdpBridge,
    tcp::{TcpListener, TcpOptions},
};
use xdp_net_http::tls::{self, TlsAcceptor, TlsConnector, TlsTransport};
use xdp_net_test::{CLIENT, MIB, SERVER, multi_queue, topology};
use xdp_net_tonic::bridge::{BridgeConnector, BridgeIncoming, BridgeTransport};

use super::{
    http::{payload, wait_sockets},
    http_tls::{contexts, contexts_with_client_alpn},
};

type Replies = Pin<Box<dyn Stream<Item = Result<Packet, Status>> + Send>>;

#[derive(Clone)]
struct EchoService {
    started: watch::Sender<usize>,
    release: watch::Receiver<bool>,
    dropped: Arc<AtomicUsize>,
}

struct DropCount(Arc<AtomicUsize>);

impl Drop for DropCount {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Release);
    }
}

fn checked<T>(request: Request<T>) -> Result<T, Status> {
    if request
        .metadata()
        .get("x-request")
        .and_then(|value| value.to_str().ok())
        != Some("metadata")
    {
        return Err(Status::invalid_argument("request metadata missing"));
    }
    Ok(request.into_inner())
}

fn response<T>(value: T) -> Response<T> {
    let mut response = Response::new(value);
    response
        .metadata_mut()
        .insert("x-reply", "metadata".parse().unwrap());
    response
}

#[tonic::async_trait]
impl Echo for EchoService {
    async fn unary(&self, request: Request<Packet>) -> Result<Response<Packet>, Status> {
        let packet = checked(request)?;
        if packet.data == b"reject"[..] {
            let mut status = Status::invalid_argument("rejected");
            status
                .metadata_mut()
                .insert("x-error", "preserved".parse().unwrap());
            return Err(status);
        }
        Ok(response(packet))
    }

    async fn upload(
        &self,
        request: Request<Streaming<Packet>>,
    ) -> Result<Response<Packet>, Status> {
        let mut input = checked(request)?;
        let mut data = BytesMut::new();
        let mut count = 0;
        while let Some(packet) = input.message().await? {
            if data.len() + packet.data.len() > MIB {
                return Err(Status::resource_exhausted("upload exceeds test limit"));
            }
            data.extend_from_slice(&packet.data);
            count += 1;
        }
        Ok(response(Packet {
            data: data.freeze(),
            count,
        }))
    }

    type WatchStream = Replies;

    async fn watch(&self, request: Request<Packet>) -> Result<Response<Replies>, Status> {
        let packet = checked(request)?;
        if packet.count == 0 {
            let started = self.started.clone();
            let mut release = self.release.clone();
            let guard = DropCount(self.dropped.clone());
            return Ok(response(Box::pin(stream::once(async move {
                let _guard = guard;
                started.send_modify(|count| *count += 1);
                release
                    .wait_for(|released| *released)
                    .await
                    .map_err(|_| Status::internal("response gate dropped"))?;
                Ok(packet)
            }))));
        }
        let count = packet.count;
        Ok(response(Box::pin(stream::unfold(
            (packet, 0),
            move |(mut packet, index)| async move {
                if index == count {
                    return None;
                }
                tokio::task::yield_now().await;
                packet.count = index;
                Some((Ok(packet.clone()), (packet, index + 1)))
            },
        ))))
    }

    type ChatStream = Replies;

    async fn chat(&self, request: Request<Streaming<Packet>>) -> Result<Response<Replies>, Status> {
        Ok(response(Box::pin(stream::try_unfold(
            checked(request)?,
            |mut input| async move { Ok(input.message().await?.map(|packet| (packet, input))) },
        ))))
    }
}

fn request(packet: Packet) -> Request<Packet> {
    let mut request = Request::new(packet);
    request
        .metadata_mut()
        .insert("x-request", "metadata".parse().unwrap());
    request
}

fn packet(length: usize, count: u32) -> Packet {
    Packet {
        data: payload(length),
        count,
    }
}

async fn exercise_rpcs<T>(client: &mut EchoClient<T>) -> Result<()>
where
    T: tonic::client::GrpcService<tonic::body::Body>,
    T::Error: Into<tonic::codegen::StdError>,
    T::ResponseBody: hyper::body::Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as hyper::body::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    let reply = client.unary(request(packet(MIB, 1))).await?;
    ensure!(
        reply
            .metadata()
            .get("x-reply")
            .context("missing response metadata")?
            .to_str()?
            == "metadata",
        "response metadata lost"
    );
    ensure!(
        reply.into_inner() == packet(MIB, 1),
        "unary payload mismatch"
    );
    let error = client
        .unary(request(Packet {
            data: Bytes::from_static(b"reject"),
            count: 1,
        }))
        .await
        .expect_err("gRPC rejection returned success");
    ensure!(
        error.code() == tonic::Code::InvalidArgument
            && error.message() == "rejected"
            && error
                .metadata()
                .get("x-error")
                .context("missing status trailer metadata")?
                .to_str()?
                == "preserved",
        "gRPC status/trailer metadata lost: {error}"
    );
    let mut upload = Request::new(stream::iter((0..32).map(|_| packet(32768, 1))));
    upload
        .metadata_mut()
        .insert("x-request", "metadata".parse().unwrap());
    let reply = client.upload(upload).await?.into_inner();
    let expected: Bytes = (0..32)
        .flat_map(|_| payload(32768))
        .collect::<Vec<_>>()
        .into();
    ensure!(
        reply.data == expected && reply.count == 32,
        "client-streaming payload mismatch"
    );
    let mut replies = client.watch(request(packet(32768, 32))).await?.into_inner();
    for index in 0..32 {
        ensure!(
            replies
                .message()
                .await?
                .context("missing server-streaming reply")?
                == packet(32768, index),
            "server-streaming reply mismatch"
        );
    }
    ensure!(
        replies.message().await?.is_none(),
        "extra server-streaming reply"
    );
    drop(replies);

    let (sender, receiver) = tokio::sync::mpsc::channel(1);
    let input = stream::unfold(receiver, |mut receiver| async move {
        receiver.recv().await.map(|packet| (packet, receiver))
    });
    let mut chat = Request::new(input);
    chat.metadata_mut()
        .insert("x-request", "metadata".parse().unwrap());
    sender.send(packet(65536, 0)).await?;
    let mut replies = client.chat(chat).await?.into_inner();
    ensure!(
        replies
            .message()
            .await?
            .context("missing first chat reply")?
            == packet(65536, 0),
        "bidirectional response before upload EOF differs"
    );
    ensure!(
        client.unary(request(packet(4096, 7))).await?.into_inner() == packet(4096, 7),
        "unary RPC could not progress alongside active bidirectional stream"
    );
    for index in 1..8 {
        sender.send(packet(65536, index)).await?;
        ensure!(
            replies.message().await?.context("missing chat reply")? == packet(65536, index),
            "bidirectional reply mismatch"
        );
    }
    drop(sender);
    ensure!(
        replies.message().await?.is_none(),
        "chat did not observe request EOF"
    );
    Ok(())
}

async fn cancel_stream<T>(
    client: &mut EchoClient<T>,
    started: &mut watch::Receiver<usize>,
    dropped: &AtomicUsize,
) -> Result<()>
where
    T: tonic::client::GrpcService<tonic::body::Body>,
    T::Error: Into<tonic::codegen::StdError>,
    T::ResponseBody: hyper::body::Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as hyper::body::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    let replies = client.watch(request(packet(64, 0))).await?.into_inner();
    tokio::time::timeout(
        Duration::from_secs(3),
        started.wait_for(|count| *count == 1),
    )
    .await
    .context("gRPC stream did not reach peer")??;
    drop(replies);
    tokio::time::timeout(Duration::from_secs(3), async {
        while dropped.load(Ordering::Acquire) != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .context("peer did not observe gRPC stream cancellation")?;
    ensure!(
        client.unary(request(packet(64, 1))).await?.into_inner() == packet(64, 1),
        "stream cancellation broke the connection"
    );
    Ok(())
}

enum LinuxIo {
    Plain(tokio::net::TcpStream),
    Tls(SslStream<tokio::net::TcpStream>),
}

impl AsyncRead for LinuxIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_read(cx, buffer),
            Self::Tls(stream) => Pin::new(stream).poll_read(cx, buffer),
        }
    }
}

impl AsyncWrite for LinuxIo {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_write(cx, data),
            Self::Tls(stream) => Pin::new(stream).poll_write(cx, data),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_flush(cx),
            Self::Tls(stream) => Pin::new(stream).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::Tls(stream) => Pin::new(stream).poll_shutdown(cx),
        }
    }
}

impl tonic::transport::server::Connected for LinuxIo {
    type ConnectInfo = ();
    fn connect_info(&self) {}
}

async fn accept_linux(
    listener: &tokio::net::TcpListener,
    tls: &Option<SslAcceptor>,
) -> Result<LinuxIo> {
    let (stream, _) = listener.accept().await?;
    if let Some(tls) = tls {
        let mut stream = SslStream::new(Ssl::new(tls.context())?, stream)?;
        Pin::new(&mut stream).accept().await?;
        ensure!(
            stream.ssl().selected_alpn_protocol() == Some(b"h2")
                && stream.ssl().servername(NameType::HOST_NAME) == Some("xdp.test"),
            "Linux gRPC peer did not observe h2/SNI"
        );
        Ok(LinuxIo::Tls(stream))
    } else {
        Ok(LinuxIo::Plain(stream))
    }
}

async fn linux_channel(tls: Option<SslConnector>) -> Result<tonic::transport::Channel> {
    if let Some(tls) = tls {
        Ok(Endpoint::from_static("https://192.0.2.2:8000")
            .connect_with_connector(tower::service_fn(move |_| {
                let tls = tls.clone();
                async move {
                    let stream = tokio::net::TcpStream::connect((SERVER, 8000)).await?;
                    let mut ssl = tls
                        .configure()
                        .map_err(io::Error::other)?
                        .into_ssl("xdp.test")
                        .map_err(io::Error::other)?;
                    ssl.set_alpn_protos(b"\x02h2").map_err(io::Error::other)?;
                    let mut stream = SslStream::new(ssl, stream).map_err(io::Error::other)?;
                    Pin::new(&mut stream)
                        .connect()
                        .await
                        .map_err(io::Error::other)?;
                    if stream.ssl().selected_alpn_protocol() != Some(b"h2") {
                        return Err(io::Error::other("gRPC server did not negotiate h2"));
                    }
                    Ok::<_, io::Error>(TokioIo::new(LinuxIo::Tls(stream)))
                }
            }))
            .await?)
    } else {
        Ok(Endpoint::from_static("http://192.0.2.2:8000")
            .connect()
            .await?)
    }
}

fn with_bridge<F: Future<Output = Result<()>>>(
    run: impl FnOnce(XdpBridge, xdp_net::ShutdownHandle) -> F,
) -> Result<()> {
    topology(false, |network| {
        let bridge = XdpBridge::new([0])?;
        let workers = bridge.clone();
        network.with_app(
            XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24)).poll_mode(PollMode::Interrupt),
            move |worker| {
                let bridge = workers.clone();
                async move { bridge.run(worker).await }
            },
            |shutdown| {
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()?;
                runtime.block_on(async {
                    tokio::time::timeout(Duration::from_secs(20), async {
                        bridge.wait_ready().await?;
                        run(bridge, shutdown.clone()).await
                    })
                    .await
                    .context("tonic bridge deadline")?
                })?;
                drop(runtime);
                shutdown.request();
                Ok(())
            },
        )?;
        ensure!(
            multi_queue::tcp_program_id(network)?.is_none(),
            "bridge left XDP attached"
        );
        Ok(())
    })
}

#[test]
fn bridge_incoming_ends_after_one_terminal_error() -> Result<()> {
    use futures_util::StreamExt;
    with_bridge(|bridge, shutdown| async move {
        let mut incoming =
            BridgeIncoming::new(bridge.listen(8000, 1, TcpOptions::default()).await?);
        shutdown.request();
        ensure!(
            matches!(incoming.next().await, Some(Err(e)) if e.kind() == io::ErrorKind::BrokenPipe),
            "missing terminal bridge error"
        );
        ensure!(
            incoming.next().await.is_none(),
            "repeated terminal accept error"
        );
        Ok(())
    })
}

#[test]
fn bridge_connector_to_linux_server() -> Result<()> {
    bridge_client(false)
}

#[test]
fn bridge_tls_transport_to_linux_server() -> Result<()> {
    bridge_client(true)
}

fn bridge_client(encrypted: bool) -> Result<()> {
    with_bridge(|bridge, _| async move {
        let listener = tokio::net::TcpListener::bind((CLIENT, 8001)).await?;
        let tls = encrypted
            .then(|| contexts_with_client_alpn(true, Some(b"\x02h2")))
            .transpose()?;
        let acceptor = tls.as_ref().map(|tls| tls.server.clone());
        let incoming = stream::unfold((listener, acceptor), |(listener, tls)| async move {
            let result = accept_linux(&listener, &tls)
                .await
                .map_err(io::Error::other);
            Some((result, (listener, tls)))
        });
        let connect = async move {
            if let Some(tls) = tls {
                let connector = tonic_tls::openssl::TlsConnector::new(
                    BridgeTransport::new(bridge),
                    tls.client,
                    "xdp.test".into(),
                );
                Endpoint::from_static("https://192.0.2.1:8001")
                    .connect_with_connector(connector)
                    .await
            } else {
                Endpoint::from_static("http://192.0.2.1:8001")
                    .connect_with_connector(BridgeConnector::new(bridge))
                    .await
            }
            .map_err(anyhow::Error::from)
        };
        bridge_rpcs(incoming, connect, false).await
    })
}

#[test]
fn bridge_incoming_from_linux_client() -> Result<()> {
    bridge_server(false)
}

#[test]
fn bridge_tls_incoming_from_linux_client() -> Result<()> {
    bridge_server(true)
}

fn bridge_server(encrypted: bool) -> Result<()> {
    with_bridge(|bridge, _| async move {
        let listener = bridge.listen(8000, 4, TcpOptions::default()).await?;
        let incoming = BridgeIncoming::new(listener);
        if encrypted {
            let tls = contexts(true)?;
            let incoming = tonic_tls::openssl::TlsIncoming::new(incoming, tls.server);
            bridge_rpcs(incoming, linux_channel(Some(tls.client)), false).await
        } else {
            bridge_rpcs(incoming, linux_channel(None), true).await
        }
    })
}

async fn bridge_rpcs<IO, E>(
    incoming: impl Stream<Item = Result<IO, E>>,
    connect: impl Future<Output = Result<tonic::transport::Channel>>,
    check_addresses: bool,
) -> Result<()>
where
    IO: AsyncRead + AsyncWrite + tonic::transport::server::Connected + Unpin + Send + 'static,
    E: Into<tonic::codegen::StdError>,
{
    let (started, mut observed) = watch::channel(0);
    let (_release, gate) = watch::channel(false);
    let dropped = Arc::new(AtomicUsize::new(0));
    let service = EchoService {
        started,
        release: gate,
        dropped: dropped.clone(),
    };
    let service = EchoServer::with_interceptor(service, move |request: Request<()>| {
        if check_addresses
            && (request.local_addr() != Some((SERVER, 8000).into())
                || !request
                    .remote_addr()
                    .is_some_and(|peer| peer.ip() == CLIENT && peer.port() != 0))
        {
            return Err(Status::internal("bridge lost TCP connection addresses"));
        }
        Ok(request)
    });
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = async {
        tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming_shutdown(incoming, async {
                stopped.await.expect("client dropped shutdown sender");
            })
            .await?;
        Ok::<_, anyhow::Error>(())
    };
    let client = async {
        let channel = connect.await?;
        let mut client = EchoClient::new(channel);
        exercise_rpcs(&mut client).await?;
        cancel_stream(&mut client, &mut observed, &dropped).await?;
        stop.send(())
            .map_err(|_| anyhow::anyhow!("tonic server stopped early"))?;
        Ok::<_, anyhow::Error>(())
    };
    tokio::try_join!(server, client)?;
    Ok(())
}

#[test]
fn native_client_unary_streaming_status_and_cancellation() -> Result<()> {
    client_acceptance(false)
}

#[test]
fn openssl_client_uses_caller_transport_for_grpc() -> Result<()> {
    client_acceptance(true)
}

fn client_acceptance(encrypted: bool) -> Result<()> {
    let contexts = if encrypted {
        Some(contexts(true)?)
    } else {
        None
    };
    let connector = contexts
        .as_ref()
        .map(|contexts| TlsConnector::new(contexts.client.clone(), "xdp.test"))
        .transpose()?;
    let (started, observed) = watch::channel(0);
    let (_release, gate) = watch::channel(false);
    let dropped = Arc::new(AtomicUsize::new(0));
    let service = EchoService {
        started,
        release: gate,
        dropped: dropped.clone(),
    };
    let (stop, mut shutdown) = watch::channel(false);
    topology(false, |network| {
        let listener = LinuxListener::bind((CLIENT, 8001))?;
        listener.set_nonblocking(true)?;
        let accepted = Arc::new(AtomicUsize::new(0));
        let peer_accepted = accepted.clone();
        network.with_app(
            XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24)),
            move |worker| {
                let connector = connector.clone();
                let stop = stop.clone();
                let mut observed = observed.clone();
                let dropped = dropped.clone();
                async move {
                    let endpoint = format!(
                        "{}://192.0.2.1:8001",
                        if encrypted { "https" } else { "http" }
                    )
                    .parse()?;
                    let channel = if let Some(tls) = connector {
                        xdp_net_tonic::connect_with_transport(
                            TlsTransport::new(worker.reactor.clone(), TcpOptions::default(), tls),
                            endpoint,
                        )
                        .await?
                    } else {
                        xdp_net_tonic::connect(&worker.reactor, endpoint).await?
                    };
                    let mut client = EchoClient::new(channel);
                    exercise_rpcs(&mut client).await?;
                    cancel_stream(&mut client, &mut observed, &dropped).await?;
                    ensure!(
                        worker.reactor.socket_count() == 1,
                        "gRPC did not reuse one native connection"
                    );
                    drop(client);
                    stop.send(true)?;
                    wait_sockets(&worker.reactor, 0).await?;
                    Ok(())
                }
            },
            |_| {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                runtime.block_on(async {
                    tokio::time::timeout(Duration::from_secs(15), async {
                        let listener = tokio::net::TcpListener::from_std(listener)?;
                        let tls = contexts.map(|contexts| contexts.server);
                        let incoming = stream::unfold(
                            (listener, tls, peer_accepted),
                            |(listener, tls, accepted)| async move {
                                let stream = accept_linux(&listener, &tls)
                                    .await
                                    .map_err(io::Error::other);
                                if stream.is_ok() {
                                    accepted.fetch_add(1, Ordering::Relaxed);
                                }
                                Some((stream, (listener, tls, accepted)))
                            },
                        );
                        tonic::transport::Server::builder()
                            .add_service(EchoServer::new(service))
                            .serve_with_incoming_shutdown(incoming, async move {
                                shutdown
                                    .wait_for(|stop| *stop)
                                    .await
                                    .expect("gRPC shutdown sender dropped");
                            })
                            .await?;
                        Ok::<_, anyhow::Error>(())
                    })
                    .await
                    .context("Linux gRPC server deadline")?
                })
            },
        )?;
        ensure!(
            accepted.load(Ordering::Relaxed) == 1,
            "gRPC client opened/replayed across extra TCP connections"
        );
        network.capture().wait(|stats| stats.tcp_packets > 0)?;
        ensure!(
            multi_queue::tcp_program_id(network)?.is_none(),
            "gRPC client left XDP attached"
        );
        Ok(())
    })
}

#[test]
fn native_server_streams_and_gracefully_drains_active_rpc() -> Result<()> {
    server_acceptance(false)
}

#[test]
fn openssl_server_accepts_caller_incoming_and_drains_grpc() -> Result<()> {
    server_acceptance(true)
}

fn server_acceptance(encrypted: bool) -> Result<()> {
    let contexts = if encrypted {
        Some(contexts(true)?)
    } else {
        None
    };
    let acceptor = contexts
        .as_ref()
        .map(|contexts| TlsAcceptor::new(contexts.server.clone()));
    let (ready, readiness) = mpsc::sync_channel(1);
    let (served, serve_completion) = mpsc::sync_channel(1);
    let (drained, completion) = mpsc::sync_channel(1);
    let (stopping, stop_observer) = mpsc::sync_channel(1);
    let (stop, shutdown) = watch::channel(false);
    let (release, gate) = watch::channel(false);
    let (started, mut observed) = watch::channel(0);
    let dropped = Arc::new(AtomicUsize::new(0));
    let service = EchoService {
        started,
        release: gate,
        dropped: dropped.clone(),
    };
    topology(false, |network| {
        network.with_app(
            XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24)),
            move |worker| {
                let (ready, served, drained, stopping) = (
                    ready.clone(),
                    served.clone(),
                    drained.clone(),
                    stopping.clone(),
                );
                let mut shutdown = shutdown.clone();
                let acceptor = acceptor.clone();
                let service = service.clone();
                async move {
                    let listener =
                        TcpListener::bind(&worker.reactor, 8000, 4, TcpOptions::default())?;
                    ready.try_send(())?;
                    let shutdown_processed = Cell::new(false);
                    let shutdown_flag = &shutdown_processed;
                    let response_gate = service.release.clone();
                    let signal = async move {
                        shutdown
                            .wait_for(|stop| *stop)
                            .await
                            .expect("gRPC shutdown sender dropped");
                        shutdown_flag.set(true);
                    };
                    let serving = async move {
                        if let Some(acceptor) = acceptor {
                            let incoming = tls::incoming(
                                listener,
                                acceptor,
                                std::num::NonZeroUsize::new(4).unwrap(),
                            );
                            xdp_net_tonic::serve_incoming(
                                incoming,
                                xdp_net_tonic::Routes::new(EchoServer::new(service)),
                            )
                            .with_graceful_shutdown(signal)
                            .await?;
                        } else {
                            xdp_net_tonic::serve(
                                listener,
                                xdp_net_tonic::Routes::new(EchoServer::new(service)),
                            )
                            .with_graceful_shutdown(signal)
                            .await?;
                        }
                        Ok::<_, anyhow::Error>(())
                    };
                    tokio::pin!(serving);
                    let mut acknowledged = false;
                    futures_util::future::poll_fn(|cx| {
                        let result = serving.as_mut().poll(cx);
                        if shutdown_processed.get() && !*response_gate.borrow() {
                            if result.is_ready() {
                                return Poll::Ready(Err(anyhow::anyhow!(
                                    "gRPC serve returned before blocked response completed: {result:?}"
                                )));
                            }
                            if !acknowledged {
                                if let Err(error) = stopping.try_send(()) {
                                    return Poll::Ready(Err(error.into()));
                                }
                                acknowledged = true;
                            }
                        }
                        result
                    })
                    .await?;
                    served.try_send(())?;
                    wait_sockets(&worker.reactor, 0).await?;
                    drained.try_send(())?;
                    Ok(())
                }
            },
            |_| {
                readiness.recv_timeout(Duration::from_secs(3))?;
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                runtime.block_on(async {
                    tokio::time::timeout(Duration::from_secs(15), async {
                        let channel =
                            linux_channel(contexts.map(|contexts| contexts.client)).await?;
                        let mut client = EchoClient::new(channel);
                        exercise_rpcs(&mut client).await?;
                        cancel_stream(&mut client, &mut observed, &dropped).await?;
                        let mut replies =
                            client.watch(request(packet(4096, 0))).await?.into_inner();
                        observed.wait_for(|count| *count == 2).await?;
                        stop.send(true)?;
                        stop_observer.recv_timeout(Duration::from_secs(3))?;
                        ensure!(
                            serve_completion.try_recv() == Err(TryRecvError::Empty),
                            "gRPC serve completed before blocked response was released"
                        );
                        ensure!(
                            completion.try_recv() == Err(TryRecvError::Empty),
                            "gRPC server drained before blocked response completed"
                        );
                        release.send(true)?;
                        ensure!(
                            replies.message().await?.context("missing drained reply")?
                                == packet(4096, 0),
                            "drained gRPC response differs"
                        );
                        ensure!(
                            replies.message().await?.is_none(),
                            "drained RPC did not finish"
                        );
                        drop(replies);
                        drop(client);
                        Ok::<_, anyhow::Error>(())
                    })
                    .await
                    .context("Linux gRPC client deadline")?
                })?;
                drop(runtime);
                serve_completion.recv_timeout(Duration::from_secs(3))?;
                completion.recv_timeout(Duration::from_secs(3))?;
                Ok(())
            },
        )?;
        network.capture().wait(|stats| stats.tcp_packets > 0)?;
        ensure!(
            multi_queue::tcp_program_id(network)?.is_none(),
            "gRPC server left XDP attached"
        );
        Ok(())
    })
}
