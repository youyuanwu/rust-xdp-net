# xdp-net-http

Worker-local HTTP clients and servers over AF_XDP TCP.
HTTP/1.1 is enabled by default; `http2`, `axum`, and `openssl` add HTTP/2,
Router serving, and optional TLS adapters. Custom transports can supply TLS/DNS.

Run these functions in [xdp-net](../xdp-net/README.md) `XdpApp::run` callbacks.
Use a **dedicated interface**, AF_XDP/BPF privileges, and a userspace IPv4 address
not assigned to Linux; never use the host's uplink.
Drain HTTP separately before returning; XdpApp shutdown cancels work.

## HTTP server

Enable `axum`. Supply a separate shutdown future to drain active connections:

```rust
use axum::{Router, routing::get};
use xdp_net::{WorkerContext, tcp::{TcpListener, TcpOptions}};

async fn server(
    worker: WorkerContext,
    shutdown: impl std::future::Future<Output = ()>,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(&worker.reactor, 8000, 8, TcpOptions::default())?;
    let router = Router::new().route("/", get(|| async { "hello" }));
    xdp_net_http::axum::serve(listener, router)
        .with_graceful_shutdown(shutdown)
        .await?;
    while worker.reactor.socket_count() != 0 {
        tokio::task::yield_now().await;
    }
    Ok(())
}
```

## HTTP client

Uses the default `http1` feature and `http-body-util` for body collection:

```rust
use bytes::Bytes;
use http_body_util::{BodyExt, Empty, Limited};
use hyper::Request;
use xdp_net::WorkerContext;
use xdp_net_http::XdpHttpClient;

async fn client(worker: WorkerContext) -> anyhow::Result<()> {
    let client = XdpHttpClient::new(worker.reactor.clone());
    let request = Request::get("http://192.0.2.2:8000/")
        .body(Empty::<Bytes>::new())?;
    let response = client.request(request).await?;
    println!("{}", response.status());
    let body = Limited::new(response.into_body(), 1024 * 1024)
        .collect().await.map_err(anyhow::Error::from_boxed)?.to_bytes();
    println!("{}", String::from_utf8_lossy(&body));
    drop(client);
    while worker.reactor.socket_count() != 0 {
        tokio::task::yield_now().await;
    }
    Ok(())
}
```
