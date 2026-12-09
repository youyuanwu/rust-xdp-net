# xdp-net-tonic

Worker-local gRPC over AF_XDP TCP or caller-supplied HTTP/2 transports.
Pass the local, non-Clone `Channel` to generated tonic clients.
TLS/DNS belong to the transport; there is no built-in retry or reconnect.

Run these functions in [xdp-net](../xdp-net/README.md) `XdpApp::run` callbacks.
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
