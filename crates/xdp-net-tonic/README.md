# xdp-net-tonic

By default, use worker-local gRPC over AF_XDP TCP or caller-supplied HTTP/2 transports.
Pass the local, non-Clone `Channel` to generated tonic clients.
TLS/DNS belong to the transport; there is no built-in retry or reconnect.
For standard `tonic::transport` on an external Tokio runtime, enable the
[bridge](#standard-tonic-transport) instead.

Run the worker-local functions in [xdp-net](../xdp-net/README.md) `XdpApp::run` callbacks.
Use a **dedicated interface**, AF_XDP/BPF privileges, and a userspace IPv4 address
not assigned to Linux; never use the host's uplink.
Drain gRPC separately before returning; XdpApp shutdown cancels work.

The examples use the generated [protocol](examples/support/xdp.echo.rs) and
[service](examples/support/server.rs) modules from the runnable echo examples.

## gRPC server

Supply a separate shutdown future to drain active RPCs:

```rust
use protocol::echo_server::EchoServer;
use service::EchoService;
use xdp_net::{WorkerContext, tcp::{TcpListener, TcpOptions}};
use xdp_net_tonic::Routes;

async fn server(
    worker: WorkerContext,
    shutdown: impl std::future::Future<Output = ()>,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(&worker.reactor, 50051, 8, TcpOptions::default())?;
    let routes = Routes::new(EchoServer::new(EchoService));
    xdp_net_tonic::serve(listener, routes)
        .with_graceful_shutdown(shutdown)
        .await?;
    while worker.reactor.socket_count() != 0 {
        tokio::task::yield_now().await;
    }
    Ok(())
}
```

## gRPC client

Pass the local channel to a generated tonic client:

```rust
use protocol::{Packet, echo_client::EchoClient};
use xdp_net::WorkerContext;

async fn client(worker: WorkerContext) -> anyhow::Result<()> {
    let channel = xdp_net_tonic::connect(
        &worker.reactor, "http://192.0.2.2:50051".parse()?,
    ).await?;
    let mut client = EchoClient::new(channel);
    let reply = client.unary(Packet {
        data: "hello".into(),
        count: 1,
    }).await?.into_inner();
    println!("{}", String::from_utf8_lossy(&reply.data));
    drop(client);
    while worker.reactor.socket_count() != 0 {
        tokio::task::yield_now().await;
    }
    Ok(())
}
```

## Standard tonic transport

Enable `xdp-net-tonic/bridge` for `tonic::transport::Server` and cloneable
`tonic::transport::Channel`. Run `XdpBridge::run` on **every** network
worker; use a clone of the bridge on the application runtime. The
[example runner](examples/support/bridge.rs) starts the blocking XDP runner,
supervises both sides, and stops XDP after the application finishes.

```rust
use tonic::transport::{Endpoint, Server};
use xdp_net::tcp::TcpOptions;
use xdp_net_tonic::bridge::{BridgeConnector, BridgeIncoming};

// Server
bridge.wait_ready().await?;
let listener = bridge.listen(50051, 8, TcpOptions::default()).await?;
Server::builder()
    .add_service(EchoServer::new(EchoService))
    .serve_with_incoming_shutdown(BridgeIncoming::new(listener), shutdown)
    .await?;

// Client, in a separate application
let channel = Endpoint::from_static("http://192.0.2.2:50051")
    .connect_with_connector(BridgeConnector::new(bridge))
    .await?;
let mut client = EchoClient::new(channel);
```

The connector requires a literal IPv4 address and explicit nonzero port.
It uses the bridge's native TCP/RSS policy, never DNS or Linux TCP.
`BridgeIo` provides Tokio I/O and `TcpConnectInfo` for local/remote addresses.
The relay copies bytes across threads; flush checks relay health without
waiting for TCP ACKs. Shutdown drains writes before sending FIN.

Run the [server](examples/grpc_bridge_server.rs) and
[client](examples/grpc_bridge_client.rs) on separate dedicated interfaces:

```sh
cargo build -p xdp-net-tonic --features bridge --examples --locked --jobs 1
sudo -A target/debug/examples/grpc_bridge_server server0 --address 192.0.2.2/24
sudo -A target/debug/examples/grpc_bridge_client client0 --address 192.0.2.1/24 http://192.0.2.2:50051
```

### OpenSSL

Enable `bridge-tls` (includes `bridge`) and depend on `tonic-tls` with its
`openssl` feature. Supply a configured `SslAcceptor` on the server, and a
verifying `SslConnector` plus the certificate name on the client. Configure
`h2` ALPN on both contexts. `BridgeTransport` only dials the underlying TCP
connection; the `tonic-tls` wrappers perform TLS.

```rust
use tonic_tls::openssl::{TlsConnector, TlsIncoming};
use xdp_net_tonic::bridge::{BridgeIncoming, BridgeTransport};

let incoming = TlsIncoming::new(BridgeIncoming::new(listener), ssl_acceptor);
let connector = TlsConnector::new(
    BridgeTransport::new(bridge), ssl_connector, "service.example".into(),
);
let channel = Endpoint::from_static("https://192.0.2.2:50051")
    .connect_with_connector(connector)
    .await?;
```
