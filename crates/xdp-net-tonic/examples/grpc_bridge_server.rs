//! Standard tonic server on a multithreaded Tokio runtime, over an XDP bridge.

#[path = "support/bridge.rs"]
mod bridge;
#[path = "support/xdp.echo.rs"]
mod protocol;
#[path = "support/server.rs"]
mod service;

use anyhow::{Context, Result};
use clap::Parser;
use protocol::echo_server::EchoServer;
use tokio::signal::unix::{SignalKind, signal};
use tonic::transport::Server;
use xdp_net::tcp::TcpOptions;
use xdp_net_tonic::bridge::BridgeIncoming;

#[derive(Parser)]
struct Args {
    #[command(flatten)]
    network: bridge::Network,
    #[arg(long, default_value_t = 50051, value_parser = clap::value_parser!(u16).range(1..))]
    port: u16,
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    let args = Args::parse();
    args.network
        .run(move |bridge| async move {
            let mut interrupt = signal(SignalKind::interrupt())?;
            let mut terminate = signal(SignalKind::terminate())?;
            bridge.wait_ready().await?;
            let listener = bridge.listen(args.port, 8, TcpOptions::default()).await?;
            let service = EchoServer::new(service::EchoService)
                .max_decoding_message_size(1024 * 1024 + 64)
                .max_encoding_message_size(1024 * 1024 + 64);
            println!("Bridged gRPC echo on port {}; Ctrl+C to drain", args.port);
            let mut stopping = false;
            Server::builder()
                .add_service(service)
                .serve_with_incoming_shutdown(BridgeIncoming::new(listener), async {
                    tokio::select! {
                        _ = interrupt.recv() => (),
                        _ = terminate.recv() => (),
                    }
                    stopping = true;
                })
                .await
                .context("tonic bridge server")?;
            anyhow::ensure!(stopping, "bridge listener stopped before shutdown");
            Ok(())
        })
        .await
}
