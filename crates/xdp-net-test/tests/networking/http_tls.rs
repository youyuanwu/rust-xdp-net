use std::{
    io::{Read, Write},
    net::TcpListener as LinuxListener,
    num::NonZeroUsize,
    pin::Pin,
    sync::{Arc, mpsc},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use axum::{Router, body::Bytes, extract::DefaultBodyLimit, routing::post};
use futures_util::io::{AsyncReadExt, AsyncWriteExt};
use http_body_util::{Empty, Full};
use hyper::{Request, Response};
use hyper_util::rt::{TokioExecutor, TokioIo};
use openssl::{
    asn1::Asn1Time,
    bn::BigNum,
    ec::{EcGroup, EcKey},
    hash::MessageDigest,
    nid::Nid,
    pkey::PKey,
    ssl::{NameType, Ssl, SslAcceptor, SslConnector, SslMethod, SslVerifyMode, SslVersion},
    x509::{
        X509, X509NameBuilder,
        extension::{BasicConstraints, SubjectAlternativeName},
    },
};
use smoltcp::wire::Ipv4Cidr;
use tokio::sync::watch;
use tokio_openssl::SslStream;
use xdp_net::{
    XdpApp,
    tcp::{TcpListener, TcpOptions},
};
use xdp_net_http::{
    ConnectionPool, Error, HttpVersion, PoolConfig, XdpHttpClient,
    tls::{self, TlsAcceptor, TlsConnector, TlsTransport},
};
use xdp_net_test::{CLIENT, MIB, SERVER, multi_queue, peer, topology};

use super::http::{payload, response_bytes, wait_sockets};

pub(super) struct Contexts {
    pub(super) server: SslAcceptor,
    pub(super) client: SslConnector,
}

pub(super) fn contexts(alpn: bool) -> Result<Contexts> {
    contexts_with_client_alpn(alpn, None)
}

pub(super) fn contexts_with_client_alpn(alpn: bool, protocols: Option<&[u8]>) -> Result<Contexts> {
    let group = EcGroup::from_curve_name(Nid::X9_62_PRIME256V1)?;
    let key = PKey::from_ec_key(EcKey::generate(&group)?)?;
    let mut name = X509NameBuilder::new()?;
    name.append_entry_by_text("CN", "xdp.test")?;
    let name = name.build();
    let mut certificate = X509::builder()?;
    certificate.set_version(2)?;
    let serial = BigNum::from_u32(1)?.to_asn1_integer()?;
    certificate.set_serial_number(&serial)?;
    certificate.set_subject_name(&name)?;
    certificate.set_issuer_name(&name)?;
    certificate.set_pubkey(&key)?;
    let not_before = Asn1Time::days_from_now(0)?;
    let not_after = Asn1Time::days_from_now(1)?;
    certificate.set_not_before(&not_before)?;
    certificate.set_not_after(&not_after)?;
    certificate.append_extension(BasicConstraints::new().critical().build()?)?;
    let san = SubjectAlternativeName::new()
        .dns("xdp.test")
        .build(&certificate.x509v3_context(None, None))?;
    certificate.append_extension(san)?;
    certificate.sign(&key, MessageDigest::sha256())?;
    let certificate = certificate.build();
    let mut server = SslAcceptor::mozilla_intermediate(SslMethod::tls())?;
    server.set_certificate(&certificate)?;
    server.set_private_key(&key)?;
    server.check_private_key()?;
    if alpn {
        tls::configure_alpn(&mut server);
    }
    let mut client = SslConnector::builder(SslMethod::tls())?;
    if let Some(protocols) = protocols {
        client.set_alpn_protos(protocols)?;
    }
    client.cert_store_mut().add_cert(certificate)?;
    Ok(Contexts {
        server: server.build(),
        client: client.build(),
    })
}

fn request(length: usize) -> Result<Request<Full<Bytes>>> {
    Ok(Request::post("https://192.0.2.1:8001/echo?q=tls").body(Full::new(payload(length)))?)
}

#[test]
fn openssl_http1_client_pools_verified_connections() -> Result<()> {
    client_acceptance(HttpVersion::Http1)
}

#[test]
fn openssl_http2_client_negotiates_alpn_and_multiplexes() -> Result<()> {
    client_acceptance(HttpVersion::Http2)
}

fn client_acceptance(version: HttpVersion) -> Result<()> {
    let contexts = contexts(true)?;
    let tls = TlsConnector::new(contexts.client, "xdp.test")?;
    topology(false, |network| {
        let listener = LinuxListener::bind((CLIENT, 8001))?;
        listener.set_nonblocking(true)?;
        network.with_app(
            XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24)),
            move |worker| {
                let tls = tls.clone();
                async move {
                    let pool = ConnectionPool::with_transport(
                        TlsTransport::new(worker.reactor.clone(), TcpOptions::default(), tls),
                        version,
                        PoolConfig::default(),
                    )?;
                    let plaintext =
                        Request::get("http://192.0.2.1:8001/").body(Empty::<Bytes>::new())?;
                    ensure!(
                        matches!(pool.request(plaintext).await, Err(Error::Connect(error))
                        if error.kind() == std::io::ErrorKind::InvalidInput),
                        "TLS pool accepted plaintext"
                    );
                    ensure!(
                        worker.reactor.socket_count() == 0,
                        "invalid TLS URI allocated a socket"
                    );
                    if version == HttpVersion::Http1 {
                        for length in [MIB, 65536] {
                            ensure!(
                                response_bytes(pool.request(request(length)?).await?).await?
                                    == payload(length),
                                "TLS HTTP/1 response mismatch"
                            );
                        }
                    } else {
                        let (first, second) = tokio::try_join!(
                            pool.request(request(MIB)?),
                            pool.request(request(65536)?)
                        )?;
                        let (first, second) =
                            tokio::try_join!(response_bytes(first), response_bytes(second))?;
                        ensure!(
                            first == payload(MIB) && second == payload(65536),
                            "TLS HTTP/2 response mismatch"
                        );
                    }
                    ensure!(
                        worker.reactor.socket_count() == 1,
                        "TLS pool did not reuse one socket"
                    );
                    pool.clear();
                    drop(pool);
                    wait_sockets(&worker.reactor, 0).await?;
                    Ok(())
                }
            },
            |_| {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                runtime.block_on(async {
                    tokio::time::timeout(Duration::from_secs(10), async {
                        let listener = tokio::net::TcpListener::from_std(listener)?;
                        let (stream, _) = listener.accept().await?;
                        let mut stream =
                            SslStream::new(Ssl::new(contexts.server.context())?, stream)?;
                        Pin::new(&mut stream).accept().await?;
                        ensure!(
                            stream.ssl().servername(NameType::HOST_NAME) == Some("xdp.test"),
                            "TLS SNI missing"
                        );
                        let expected: &[u8] = if version == HttpVersion::Http1 {
                            b"http/1.1"
                        } else {
                            b"h2"
                        };
                        ensure!(
                            stream.ssl().selected_alpn_protocol() == Some(expected),
                            "TLS ALPN mismatch"
                        );
                        let barrier = Arc::new(tokio::sync::Barrier::new(2));
                        let service = hyper::service::service_fn(
                            move |request: Request<hyper::body::Incoming>| {
                                let barrier = barrier.clone();
                                async move {
                                    ensure!(
                                        request.uri().path_and_query().map(|path| path.as_str())
                                            == Some("/echo?q=tls"),
                                        "TLS HTTP request target mismatch"
                                    );
                                    ensure!(
                                        version != HttpVersion::Http1
                                            || request.headers()["host"] == "192.0.2.1:8001",
                                        "TLS HTTP Host mismatch"
                                    );
                                    let bytes =
                                        http_body_util::BodyExt::collect(request.into_body())
                                            .await?
                                            .to_bytes();
                                    ensure!(
                                        bytes == payload(bytes.len()),
                                        "TLS request payload corruption"
                                    );
                                    if version != HttpVersion::Http1 {
                                        barrier.wait().await;
                                    }
                                    Ok::<_, anyhow::Error>(Response::new(Full::new(bytes)))
                                }
                            },
                        );
                        if version == HttpVersion::Http1 {
                            hyper::server::conn::http1::Builder::new()
                                .serve_connection(TokioIo::new(stream), service)
                                .await?;
                        } else {
                            hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                                .serve_connection(TokioIo::new(stream), service)
                                .await?;
                        }
                        Ok::<_, anyhow::Error>(())
                    })
                    .await
                    .context("Linux TLS server deadline")?
                })
            },
        )?;
        network.capture().wait(|stats| stats.tcp_packets > 0)?;
        Ok(())
    })
}

#[test]
fn openssl_client_rejects_certificates_names_alpn_and_cancels_handshake() -> Result<()> {
    let contexts = contexts(false)?;
    // TLS1.2 makes negative peer-verification handshakes observable at accept.
    let mut server = SslAcceptor::mozilla_intermediate(SslMethod::tls())?;
    server.set_certificate(
        contexts
            .server
            .context()
            .certificate()
            .context("missing test certificate")?,
    )?;
    server.set_private_key(
        contexts
            .server
            .context()
            .private_key()
            .context("missing test key")?,
    )?;
    server.set_max_proto_version(Some(SslVersion::TLS1_2))?;
    let contexts = Contexts {
        server: server.build(),
        client: contexts.client,
    };
    let mut untrusted_context = SslConnector::builder(SslMethod::tls())?;
    untrusted_context.set_verify(SslVerifyMode::NONE);
    let untrusted = TlsConnector::new(untrusted_context.build(), "xdp.test")?;
    let wrong_name = TlsConnector::new(contexts.client.clone(), "wrong.test")?;
    let no_alpn = TlsConnector::new(contexts.client.clone(), "xdp.test")?;
    let (started, start) = watch::channel(false);
    topology(false, |network| {
        let listener = LinuxListener::bind((CLIENT, 8001))?;
        network.with_app(
            XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24)),
            move |worker| {
                let (untrusted, wrong_name, no_alpn) =
                    (untrusted.clone(), wrong_name.clone(), no_alpn.clone());
                let mut start = start.clone();
                async move {
                    let remote: hyper::Uri = "https://192.0.2.1:8001/".parse()?;
                    for (tls, version, message) in [
                        (untrusted, HttpVersion::Http1, "untrusted certificate"),
                        (wrong_name, HttpVersion::Http1, "wrong name"),
                        (no_alpn.clone(), HttpVersion::Http2, "missing h2 ALPN"),
                    ] {
                        let client = XdpHttpClient::with_transport(
                            TlsTransport::new(worker.reactor.clone(), TcpOptions::default(), tls),
                            version,
                        );
                        let result = client.connect_uri(remote.clone()).await;
                        match result {
                            Err(Error::Connect(error)) => ensure!(
                                error.get_ref().is_some()
                                    || error.kind() == std::io::ErrorKind::InvalidData,
                                "TLS failure lost its cause: {error}"
                            ),
                            Err(error) => return Err(error.into()),
                            Ok(_) => anyhow::bail!("TLS accepted {message}"),
                        }
                        wait_sockets(&worker.reactor, 0).await?;
                    }
                    let client = XdpHttpClient::with_transport(
                        TlsTransport::new(worker.reactor.clone(), TcpOptions::default(), no_alpn),
                        HttpVersion::Http1,
                    );
                    let mut pending = Box::pin(client.connect_uri(remote));
                    tokio::select! {
                        result = start.wait_for(|started| *started) => { result?; }
                        result = &mut pending => {
                            match result {
                                Ok(_) => anyhow::bail!("stalled TLS handshake completed"),
                                Err(error) => return Err(error.into()),
                            }
                        }
                    }
                    drop(pending);
                    wait_sockets(&worker.reactor, 0).await?;
                    Ok(())
                }
            },
            |_| {
                for index in 0..3 {
                    let (stream, _) = listener.accept()?;
                    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
                    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
                    let result = contexts.server.accept(stream);
                    if index < 2 {
                        ensure!(
                            result.is_err(),
                            "Linux peer accepted rejected certificate handshake"
                        );
                    } else {
                        let mut stream =
                            result.map_err(|error| anyhow::anyhow!("Linux TLS accept: {error}"))?;
                        let mut byte = [0];
                        let result = stream.read(&mut byte);
                        ensure!(
                            result.is_err() || matches!(result, Ok(0)),
                            "HTTP/2 sent data without h2 ALPN"
                        );
                    }
                }
                let (mut stalled, _) = listener.accept()?;
                stalled.set_read_timeout(Some(Duration::from_secs(5)))?;
                let mut hello = [0; 5];
                stalled.read_exact(&mut hello)?;
                ensure!(
                    hello[0] == 22,
                    "stalled client did not send a TLS handshake"
                );
                started.send(true)?;
                let mut data = Vec::new();
                stalled.read_to_end(&mut data)?;
                Ok(())
            },
        )
    })
}

#[test]
fn openssl_server_isolates_bad_and_stalled_peers_and_drains() -> Result<()> {
    let contexts = contexts(true)?;
    let acceptor = TlsAcceptor::new(contexts.server);
    let (stop, shutdown) = watch::channel(false);
    let (ready, readiness) = mpsc::sync_channel(1);
    topology(false, |network| {
        network.with_app(
            XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24)),
            move |worker| {
                let acceptor = acceptor.clone();
                let ready = ready.clone();
                let mut shutdown = shutdown.clone();
                async move {
                    let listener =
                        TcpListener::bind(&worker.reactor, 8000, 4, TcpOptions::default())?;
                    let router = Router::new()
                        .route("/echo", post(|bytes: Bytes| async move { bytes }))
                        .layer(DefaultBodyLimit::max(MIB));
                    ready.try_send(())?;
                    let incoming = tls::incoming(listener, acceptor, NonZeroUsize::new(3).unwrap());
                    xdp_net_http::axum::serve_incoming(incoming, router)
                        .with_graceful_shutdown(async move {
                            shutdown
                                .wait_for(|stop| *stop)
                                .await
                                .expect("HTTP shutdown sender dropped");
                        })
                        .await?;
                    wait_sockets(&worker.reactor, 0).await?;
                    Ok(())
                }
            },
            |_| {
                readiness.recv_timeout(Duration::from_secs(3))?;
                let mut stalled = peer::connect()?;
                let mut bad = peer::connect()?;
                bad.write_all(&[0x16, 0x03, 0x03, 0, 1, 0])?;
                drop(bad);
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                runtime.block_on(async {
                    tokio::time::timeout(Duration::from_secs(10), async {
                        for http2 in [false, true] {
                            let socket = tokio::net::TcpStream::connect((SERVER, 8000)).await?;
                            let mut ssl = contexts.client.configure()?.into_ssl("xdp.test")?;
                            ssl.set_alpn_protos(if http2 { b"\x02h2" } else { b"\x08http/1.1" })?;
                            let mut stream = SslStream::new(ssl, socket)?;
                            Pin::new(&mut stream).connect().await?;
                            if http2 {
                                ensure!(
                                    stream.ssl().selected_alpn_protocol() == Some(b"h2"),
                                    "server did not negotiate h2"
                                );
                                let (mut sender, driver) = hyper::client::conn::http2::handshake(
                                    TokioExecutor::new(),
                                    TokioIo::new(stream),
                                )
                                .await?;
                                let driver = tokio::spawn(driver);
                                let response = sender
                                    .send_request(
                                        Request::post("https://xdp.test/echo")
                                            .body(Full::new(payload(MIB)))?,
                                    )
                                    .await?;
                                ensure!(
                                    response_bytes(response).await? == payload(MIB),
                                    "server TLS HTTP/2 body mismatch"
                                );
                                stop.send(true)?;
                                drop(sender);
                                driver.await??;
                            } else {
                                let (mut sender, driver) =
                                    hyper::client::conn::http1::handshake(TokioIo::new(stream))
                                        .await?;
                                let driver = tokio::spawn(driver);
                                let response = sender
                                    .send_request(
                                        Request::post("/echo")
                                            .header("Host", "xdp.test")
                                            .body(Full::new(payload(65536)))?,
                                    )
                                    .await?;
                                ensure!(
                                    response_bytes(response).await? == payload(65536),
                                    "server TLS HTTP/1 body mismatch"
                                );
                                drop(sender);
                                driver.await??;
                            }
                        }
                        Ok::<_, anyhow::Error>(())
                    })
                    .await
                    .context("Linux TLS client deadline")?
                })?;
                drop(runtime);
                let mut byte = [0];
                ensure!(
                    stalled.read(&mut byte)? == 0,
                    "HTTP drain did not cancel pending handshake"
                );
                Ok(())
            },
        )?;
        ensure!(
            multi_queue::tcp_program_id(network)?.is_none(),
            "TLS server left XDP attached"
        );
        Ok(())
    })
}

#[test]
fn openssl_stream_flush_waits_for_ack_and_half_close_keeps_reads() -> Result<()> {
    let contexts = contexts(true)?;
    let acceptor = TlsAcceptor::new(contexts.server);
    let (ready, readiness) = mpsc::sync_channel(1);
    let (blocked, blocked_receiver) = mpsc::sync_channel(1);
    let (send, sending) = watch::channel(false);
    topology(false, |network| {
        network.with_app(
            XdpApp::new("server0", Ipv4Cidr::new(SERVER, 24)),
            move |worker| {
                let acceptor = acceptor.clone();
                let (ready, blocked) = (ready.clone(), blocked.clone());
                let mut sending = sending.clone();
                async move {
                    let mut listener =
                        TcpListener::bind(&worker.reactor, 8000, 1, TcpOptions::default())?;
                    ready.try_send(())?;
                    let mut stream = acceptor.accept(listener.accept().await?).await?;
                    sending.wait_for(|send| *send).await?;
                    stream.write_all(&payload(1024)).await?;
                    ensure!(
                        tokio::time::timeout(Duration::from_millis(100), stream.flush())
                            .await
                            .is_err(),
                        "TLS flush returned before the peer acknowledged ciphertext"
                    );
                    blocked.try_send(())?;
                    stream.close().await?;
                    let mut reply = Vec::new();
                    stream.read_to_end(&mut reply).await?;
                    ensure!(
                        reply == b"reply after TLS write EOF",
                        "TLS half-close lost readable data"
                    );
                    drop(stream);
                    drop(listener);
                    wait_sockets(&worker.reactor, 0).await?;
                    Ok(())
                }
            },
            |_| {
                readiness.recv_timeout(Duration::from_secs(3))?;
                let socket = peer::connect()?;
                let mut stream = contexts
                    .client
                    .connect("xdp.test", socket)
                    .map_err(|error| anyhow::anyhow!("Linux TLS connect: {error}"))?;
                let mut impairment = peer::Impairment::new("acks")?;
                send.send(true)?;
                let mut body = vec![0; 1024];
                stream.read_exact(&mut body)?;
                ensure!(body == payload(1024), "TLS wire payload mismatch");
                blocked_receiver.recv_timeout(Duration::from_secs(3))?;
                ensure!(impairment.stats()?.1 > 0, "flush test did not drop ACKs");
                impairment.finish()?;
                let mut byte = [0];
                ensure!(
                    stream.read(&mut byte)? == 0,
                    "TLS close_notify was not sent"
                );
                stream.write_all(b"reply after TLS write EOF")?;
                stream.shutdown()?;
                Ok(())
            },
        )
    })
}
