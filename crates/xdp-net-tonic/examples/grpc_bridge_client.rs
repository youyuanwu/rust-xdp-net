//! Standard tonic channel on a multithreaded Tokio runtime, over an XDP bridge.

#[path = "support/bridge.rs"]
mod bridge;
#[path = "support/xdp.echo.rs"]
mod protocol;

use anyhow::{Result, ensure};
use clap::Parser;
use protocol::{Packet, echo_client::EchoClient};
use tonic::transport::Endpoint;
use xdp_net_tonic::bridge::BridgeConnector;

#[derive(Parser)]
struct Args {
    #[command(flatten)]
    network: bridge::Network,
    /// Cleartext endpoint, e.g. http://192.0.2.1:50051
    endpoint: String,
    #[arg(long, default_value = "gRPC over the XDP bridge")]
    message: String,
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    let args = Args::parse();
    ensure!(args.message.len() <= 1024 * 1024, "message exceeds 1 MiB");
    let endpoint = Endpoint::from_shared(args.endpoint)?;
    args.network
        .run(move |bridge| async move {
            bridge.wait_ready().await?;
            let channel = endpoint
                .connect_with_connector(BridgeConnector::new(bridge))
                .await?;
            let mut client = EchoClient::new(channel).max_decoding_message_size(1024 * 1024 + 64);
            let packet = Packet {
                data: args.message.into(),
                count: 1,
            };
            let reply = client.unary(packet.clone()).await?.into_inner();
            ensure!(reply == packet, "unary response differs");
            println!("unary: {}", String::from_utf8_lossy(&reply.data));
            Ok(())
        })
        .await
}
