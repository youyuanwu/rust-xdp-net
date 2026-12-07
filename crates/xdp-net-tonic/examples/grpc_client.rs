//! Run on a dedicated interface; never use the host's uplink.

#[path = "support/xdp.echo.rs"]
mod protocol;

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use clap::Parser;
use hyper::Uri;
use protocol::{Packet, echo_client::EchoClient};
use smoltcp::wire::Ipv4Cidr;
use xdp_net::XdpApp;

#[derive(Parser)]
#[command(about = "gRPC over AF_XDP on a dedicated interface (never the host uplink)")]
struct Args {
    interface: String,
    /// Userspace IPv4 address/prefix; do not assign this address to Linux
    #[arg(long, default_value = "192.0.2.2/24")]
    address: String,
    /// Absolute cleartext endpoint with a literal IPv4 host
    endpoint: Uri,
    #[arg(long, default_value = "gRPC over AF_XDP")]
    message: String,
    #[arg(long)]
    gateway: Option<std::net::Ipv4Addr>,
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    let args = Args::parse();
    ensure!(args.message.len() <= 1024 * 1024, "message exceeds 1 MiB");
    let address = args
        .address
        .parse::<Ipv4Cidr>()
        .map_err(|()| anyhow::anyhow!("expected an IPv4 CIDR such as 192.0.2.2/24"))?;
    let mut app = XdpApp::new(args.interface, address);
    if let Some(gateway) = args.gateway {
        app = app.gateway(gateway);
    }
    app.run(move |worker| {
        let endpoint = args.endpoint.clone();
        let message = Bytes::copy_from_slice(args.message.as_bytes());
        async move {
            let channel = xdp_net_tonic::connect(&worker.reactor, endpoint).await?;
            let mut client = EchoClient::new(channel).max_decoding_message_size(1024 * 1024 + 64);
            let packet = Packet {
                data: message,
                count: 1,
            };
            let reply = client.unary(packet.clone()).await?.into_inner();
            ensure!(reply == packet, "unary response differs");
            println!("unary: {}", String::from_utf8_lossy(&reply.data));
            let mut replies = client
                .chat(futures_util::stream::iter([packet.clone(), packet.clone()]))
                .await?
                .into_inner();
            for _ in 0..2 {
                ensure!(
                    replies.message().await?.context("missing chat reply")? == packet,
                    "chat response differs"
                );
            }
            ensure!(replies.message().await?.is_none(), "unexpected chat reply");
            println!("chat: two exact replies");
            drop(replies);
            drop(client);
            while worker.reactor.socket_count() != 0 {
                tokio::task::yield_now().await;
            }
            Ok(())
        }
    })
}
