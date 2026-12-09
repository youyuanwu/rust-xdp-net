//! HTTP adapters for worker-local AF_XDP TCP sockets.
//!
//! Run clients and servers on the owning worker's Tokio LocalSet, alongside its
//! reactor. Protocol handling and connection task ownership belong to
//! [`http_local`]. Clients/pools accept caller-supplied [`Transport`] connectors;
//! servers accept caller-supplied incoming I/O. TLS, resolution and routing policy
//! belong to those transports, not HTTP. Native TCP constructors are conveniences.
//!
//! HTTP/1.1 is enabled by default. `http2` adds cleartext HTTP/2 clients and
//! automatic HTTP/1.1/HTTP/2 serving. `axum` adds a native-listener Router adapter.
//! HTTP dependencies remain separate from the core `xdp-net` crate.
//! `openssl` adds standalone verified TLS transports and concurrent server
//! handshake helpers using tokio-openssl. Pass those explicitly to the ordinary
//! HTTP APIs, or provide your own TLS transport. There is no default TLS handshake
//! timeout; cancel the owning future to stop a handshake.
//!
//! Stop HTTP with a separate graceful-shutdown signal, consume/drop response
//! bodies, and await native socket cleanup before returning an XdpApp callback.
//! XdpApp shutdown cancels callbacks instead of draining HTTP. There is no default
//! HTTP drain timeout; client drivers are local tasks with Hyper's asynchronous
//! lifetime semantics and no explicit close/abort API. Configure a tracing
//! subscriber to observe their errors.
//!
//! Native sockets require a dedicated interface, AF_XDP/BPF privileges, and a
//! userspace IPv4 address not assigned to Linux; never use the host's uplink.
//! Call these functions inside an [`XdpApp::run`](xdp_net::XdpApp::run) callback.
//!
//! # HTTP server
//!
//! Enable `axum`. Supply a separate shutdown future to drain active connections:
//!
//! ```no_run
//! # #[cfg(feature = "axum")]
//! # mod example {
//! use axum::{Router, routing::get};
//! use xdp_net::{WorkerContext, tcp::{TcpListener, TcpOptions}};
//!
//! async fn server(
//!     worker: WorkerContext,
//!     shutdown: impl std::future::Future<Output = ()>,
//! ) -> anyhow::Result<()> {
//!     let listener = TcpListener::bind(&worker.reactor, 8000, 8, TcpOptions::default())?;
//!     let router = Router::new().route("/", get(|| async { "hello" }));
//!     xdp_net_http::axum::serve(listener, router)
//!         .with_graceful_shutdown(shutdown)
//!         .await?;
//!     while worker.reactor.socket_count() != 0 {
//!         tokio::task::yield_now().await;
//!     }
//!     Ok(())
//! }
//! # }
//! ```
//!
//! # HTTP client
//!
//! Uses the default `http1` feature and `http-body-util` for body collection:
//!
//! ```no_run
//! # #[cfg(feature = "http1")]
//! # mod example {
//! use bytes::Bytes;
//! use http_body_util::{BodyExt, Empty, Limited};
//! use hyper::Request;
//! use xdp_net::WorkerContext;
//! use xdp_net_http::XdpHttpClient;
//!
//! async fn client(worker: WorkerContext) -> anyhow::Result<()> {
//!     let client = XdpHttpClient::new(worker.reactor.clone());
//!     let request = Request::get("http://192.0.2.2:8000/")
//!         .body(Empty::<Bytes>::new())?;
//!     let response = client.request(request).await?;
//!     println!("{}", response.status());
//!     let body = Limited::new(response.into_body(), 1024 * 1024)
//!         .collect().await.map_err(anyhow::Error::from_boxed)?.to_bytes();
//!     println!("{}", String::from_utf8_lossy(&body));
//!     drop(client);
//!     while worker.reactor.socket_count() != 0 {
//!         tokio::task::yield_now().await;
//!     }
//!     Ok(())
//! }
//! # }
//! ```

pub use http_local::{BoxError, LocalExecutor};

#[cfg(feature = "http1")]
mod client;
#[cfg(feature = "http1")]
mod pool;
#[cfg(feature = "openssl")]
pub mod tls;
#[cfg(feature = "http2")]
pub use client::http2_connect;
#[cfg(feature = "http1")]
pub use client::{ClientConfig, Error, TcpConnector, Transport, XdpHttpClient, http1_connect};
#[cfg(feature = "http1")]
pub use pool::{ConnectionPool, PoolConfig, PooledBody};

#[cfg(feature = "http1")]
pub use http_local::{
    Connection, HttpVersion, ResponseFuture, Serve, ServeError, serve as serve_incoming,
    serve_connection,
};

#[cfg(feature = "http1")]
use futures_core::Stream;
#[cfg(feature = "http1")]
use std::io;
#[cfg(feature = "http1")]
use xdp_net::tcp::{TcpListener, TcpStream};

/// Adapt a native listener without changing socket ownership or retrying errors.
///
/// An accept error is yielded once, then the stream ends. Servers treat accept
/// errors as terminal; native socket and port limits remain unchanged.
#[cfg(feature = "http1")]
pub fn incoming(listener: TcpListener) -> impl Stream<Item = io::Result<TcpStream>> {
    futures_util::stream::try_unfold(listener, |mut listener| async move {
        let stream = listener.accept().await?;
        Ok(Some((stream, listener)))
    })
}

/// Serve a cloneable Tower service on a native TCP listener.
///
/// Use the returned builder's `http1_half_close(true)` for clients that send FIN
/// before reading responses, and `with_graceful_shutdown` to stop acceptance and
/// join active connections. HTTP errors are logged and isolated; accept errors
/// and connection-task panics fail the server.
#[cfg(feature = "http1")]
pub fn serve<S>(
    listener: TcpListener,
    service: S,
) -> Serve<'static, impl Stream<Item = io::Result<TcpStream>>, S> {
    http_local::serve(incoming(listener), service)
}

/// Native-listener serving for axum Routers; handler/state bounds are unchanged.
#[cfg(feature = "axum")]
pub mod axum {
    use super::*;
    use ::axum::Router;

    /// Serve a Router on its owning worker with the shared HTTP lifecycle.
    pub fn serve(
        listener: TcpListener,
        router: Router,
    ) -> Serve<'static, impl Stream<Item = io::Result<TcpStream>>, Router> {
        super::serve(listener, router)
    }

    /// Serve caller-supplied connected I/O, including custom TLS transports.
    pub fn serve_incoming<'a, I>(incoming: I, router: Router) -> Serve<'a, I, Router> {
        http_local::axum::serve(incoming, router)
    }
}
