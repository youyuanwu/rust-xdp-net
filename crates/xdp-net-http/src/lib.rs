//! HTTP adapters for worker-local AF_XDP TCP sockets.
//!
//! Run clients and servers on the owning worker's Tokio LocalSet, alongside its
//! reactor. Protocol handling and connection task ownership belong to
//! [`http_local`]; no bridge, DNS resolver or TLS transport is added.
//!
//! HTTP/1.1 is enabled by default. `http2` adds cleartext HTTP/2 clients and
//! automatic HTTP/1.1/HTTP/2 serving. `axum` adds a native-listener Router adapter.
//! HTTP dependencies remain separate from the core `xdp-net` crate.
//!
//! Stop HTTP with a separate graceful-shutdown signal, consume/drop response
//! bodies, and await native socket cleanup before returning an XdpApp callback.
//! XdpApp shutdown cancels callbacks instead of draining HTTP. There is no default
//! HTTP drain timeout; client drivers are local tasks with Hyper's asynchronous
//! lifetime semantics and no explicit close/abort API. Configure a tracing
//! subscriber to observe their errors.

pub use http_local::{BoxError, LocalExecutor};

#[cfg(feature = "http1")]
mod client;
#[cfg(feature = "http1")]
mod pool;
#[cfg(feature = "http2")]
pub use client::http2_connect;
#[cfg(feature = "http1")]
pub use client::{ClientConfig, Error, XdpHttpClient, http1_connect};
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
}
