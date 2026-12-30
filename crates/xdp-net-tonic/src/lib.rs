//! Worker-local gRPC over caller-supplied HTTP/2 transports. The optional
//! `bridge` module instead supports standard tonic transport on external runtimes.
//!
//! Run on the TCP reactor's Tokio LocalSet. [`Channel`] implements tonic's
//! `GrpcService`, so generated clients use `Client::new(channel)` instead of
//! tonic's native `Send` channel. Generated service, handler, message and
//! streaming bounds are unchanged. Channels are not `Clone`; response streams
//! can outlive the client and keep its connection alive.
//!
//! [`connect`] is the native cleartext IPv4 convenience. [`connect_with_transport`]
//! accepts the same local transport boundary as `xdp-net-http`; dialing, DNS,
//! proxying, TLS verification/SNI and HTTP/2 ALPN belong to that transport.
//! [`serve_incoming`] accepts connected I/O, including caller-provided TLS.
//! The worker-local API has no TLS provider or implicit transport fallback.
//!
//! Stop servers with their separate graceful-shutdown signal, finish/drop RPC
//! futures and streams, and await native socket cleanup before returning from
//! an XdpApp callback. XdpApp shutdown cancels work rather than draining gRPC.
//! There is no implicit drain deadline, retry, reconnect, or connection pool.
//! Configure tracing to observe connection errors.
//!
//! Native sockets require a dedicated interface, AF_XDP/BPF privileges, and a
//! userspace IPv4 address not assigned to Linux; never use the host's uplink.
//! Call these functions inside an [`XdpApp::run`](xdp_net::XdpApp::run) callback.
//! The `protocol` and `service` modules below are the generated protobuf types and
//! service implementation from the [echo examples].
//!
//! [echo examples]: https://github.com/youyuanwu/rust-xdp-net/tree/main/crates/xdp-net-tonic/examples/support
//!
//! # gRPC server
//!
//! Supply a separate shutdown future to drain active RPCs:
//!
//! ```no_run
//! # mod protocol { include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/support/xdp.echo.rs")); }
//! # mod service { include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/support/server.rs")); }
//! use protocol::echo_server::EchoServer;
//! use service::EchoService;
//! use xdp_net::{WorkerContext, tcp::{TcpListener, TcpOptions}};
//! use xdp_net_tonic::Routes;
//!
//! async fn server(
//!     worker: WorkerContext,
//!     shutdown: impl std::future::Future<Output = ()>,
//! ) -> anyhow::Result<()> {
//!     let listener = TcpListener::bind(&worker.reactor, 50051, 8, TcpOptions::default())?;
//!     let routes = Routes::new(EchoServer::new(EchoService));
//!     xdp_net_tonic::serve(listener, routes)
//!         .with_graceful_shutdown(shutdown)
//!         .await?;
//!     while worker.reactor.socket_count() != 0 {
//!         tokio::task::yield_now().await;
//!     }
//!     Ok(())
//! }
//! # fn main() {}
//! ```
//!
//! # gRPC client
//!
//! Pass the local channel to a generated tonic client:
//!
//! ```no_run
//! # mod protocol { include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/support/xdp.echo.rs")); }
//! use protocol::{Packet, echo_client::EchoClient};
//! use xdp_net::WorkerContext;
//!
//! async fn client(worker: WorkerContext) -> anyhow::Result<()> {
//!     let channel = xdp_net_tonic::connect(
//!         &worker.reactor, "http://192.0.2.2:50051".parse()?,
//!     ).await?;
//!     let mut client = EchoClient::new(channel);
//!     let reply = client.unary(Packet {
//!         data: "hello".into(),
//!         count: 1,
//!     }).await?.into_inner();
//!     println!("{}", String::from_utf8_lossy(&reply.data));
//!     drop(client);
//!     while worker.reactor.socket_count() != 0 {
//!         tokio::task::yield_now().await;
//!     }
//!     Ok(())
//! }
//! # fn main() {}
//! ```

#[cfg(feature = "bridge")]
pub mod bridge;

use std::{fmt, io};

use futures_core::Stream;
use hyper::Uri;
use xdp_net::{
    runtime::ReactorHandle,
    tcp::{TcpListener, TcpOptions, TcpStream},
};
use xdp_net_http::{HttpVersion, TcpConnector, Transport, XdpHttpClient};

pub use http_local::tonic::{Channel, ChannelError, serve as serve_incoming, validate_endpoint};
pub use http_local::{Serve, ServeError};
pub use tonic::service::Routes;

/// Endpoint validation, caller transport setup, or HTTP/2 handshake failure.
#[derive(Debug)]
pub enum ConnectError<E = io::Error> {
    /// The URI or protocol cannot be used as a gRPC channel endpoint.
    Endpoint(ChannelError),
    /// The transport setup or HTTP/2 handshake failed.
    Transport(xdp_net_http::Error<E>),
}

impl<E: fmt::Display> fmt::Display for ConnectError<E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Endpoint(error) => error.fmt(formatter),
            Self::Transport(error) => error.fmt(formatter),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for ConnectError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Endpoint(error) => Some(error),
            Self::Transport(error) => Some(error),
        }
    }
}

/// Dial native AF_XDP TCP and handshake cleartext HTTP/2.
///
/// Requires an absolute `http` URI with a literal IPv4 host and nonzero port.
/// Native ephemeral-port/RSS selection and default TCP options are preserved.
pub async fn connect(reactor: &ReactorHandle, endpoint: Uri) -> Result<Channel, ConnectError> {
    connect_with_transport(
        TcpConnector::new(reactor.clone(), TcpOptions::default()),
        endpoint,
    )
    .await
}

/// Validate a gRPC endpoint before dialing through a caller-supplied transport.
///
/// The connector receives the original complete URI and [`HttpVersion::Http2`].
/// For `https`, it must return TLS-connected I/O suitable for HTTP/2; there is
/// no plaintext downgrade. No `Send` bounds are imposed on connector, future,
/// I/O, or error. Use [`Channel::new`] for an already-handshaken connection.
pub async fn connect_with_transport<C: Transport>(
    transport: C,
    endpoint: Uri,
) -> Result<Channel, ConnectError<C::Error>> {
    validate_endpoint(&endpoint).map_err(ConnectError::Endpoint)?;
    let connection = XdpHttpClient::with_transport(transport, HttpVersion::Http2)
        .connect_uri(endpoint.clone())
        .await
        .map_err(ConnectError::Transport)?;
    Channel::new(connection, endpoint).map_err(ConnectError::Endpoint)
}

/// Serve tonic routes on a native listener using tracked local connection tasks.
///
/// Use `with_graceful_shutdown` on the returned builder to stop accepting and
/// join active connections. Accept errors and connection-task panics are
/// terminal; individual HTTP connection errors are logged and isolated.
/// Tonic's generated service bounds and RPC status semantics are unchanged.
pub fn serve(
    listener: TcpListener,
    routes: Routes,
) -> Serve<'static, impl Stream<Item = io::Result<TcpStream>>, axum::Router> {
    serve_incoming(xdp_net_http::incoming(listener), routes)
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, rc::Rc};

    use super::*;
    use tokio_util::compat::Compat;

    #[tokio::test(flavor = "current_thread")]
    async fn endpoint_validation_precedes_local_transport_and_preserves_its_error() {
        let calls = Rc::new(Cell::new(0));
        let observed = calls.clone();
        let transport = move |uri: Uri, version| {
            let calls = observed.clone();
            async move {
                calls.set(calls.get() + 1);
                assert_eq!(version, HttpVersion::Http2);
                tokio::task::yield_now().await;
                Err::<Compat<tokio::io::DuplexStream>, _>(Rc::new(uri))
            }
        };
        for endpoint in [
            "/relative",
            "ftp://service.test",
            "http://user@service.test",
        ] {
            assert!(matches!(
                connect_with_transport(&transport, endpoint.parse().unwrap()).await,
                Err(ConnectError::Endpoint(_))
            ));
        }
        assert_eq!(calls.get(), 0);
        let endpoint: Uri = "https://service.test:443/prefix?q=1".parse().unwrap();
        match connect_with_transport(transport, endpoint.clone()).await {
            Err(ConnectError::Transport(xdp_net_http::Error::Connect(error))) => {
                assert_eq!(*error, endpoint);
            }
            _ => panic!("caller transport error was not preserved"),
        }
        assert_eq!(calls.get(), 1);
    }
}
