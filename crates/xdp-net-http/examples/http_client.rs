//! Run on a dedicated interface; never use the host's uplink.

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use clap::{Parser, ValueEnum};
use http_body_util::{BodyExt, Empty, Limited};
use hyper::{Request, Uri};
use smoltcp::wire::Ipv4Cidr;
use xdp_net::XdpApp;
use xdp_net_http::{ClientConfig, HttpVersion, XdpHttpClient};

#[derive(Clone, Copy, ValueEnum)]
enum Protocol {
    Http1,
    #[cfg(feature = "http2")]
    Http2,
}

#[derive(Parser)]
#[command(about = "HTTP GET over AF_XDP on a dedicated interface (never the host uplink)")]
struct Args {
    interface: String,
    /// Userspace IPv4 address/prefix; do not assign this address to Linux
    #[arg(long, default_value = "192.0.2.2/24")]
    address: String,
    /// Absolute cleartext URI with a literal IPv4 host
    uri: Uri,
    #[arg(long, value_enum, default_value = "http1")]
    protocol: Protocol,
    #[arg(long)]
    gateway: Option<std::net::Ipv4Addr>,
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    let args = Args::parse();
    let address = args
        .address
        .parse::<Ipv4Cidr>()
        .map_err(|()| anyhow::anyhow!("expected an IPv4 CIDR such as 192.0.2.2/24"))?;
    let mut app = XdpApp::new(args.interface, address);
    if let Some(gateway) = args.gateway {
        app = app.gateway(gateway);
    }
    app.run(move |worker| {
        let uri = args.uri.clone();
        async move {
            let config = ClientConfig {
                http_version: match args.protocol {
                    Protocol::Http1 => HttpVersion::Http1,
                    #[cfg(feature = "http2")]
                    Protocol::Http2 => HttpVersion::Http2,
                },
                ..ClientConfig::default()
            };
            let client = XdpHttpClient::with_config(worker.reactor.clone(), config);
            let request = Request::get(uri).body(Empty::<Bytes>::new())?;
            let response = client.request(request).await.context("HTTP GET")?;
            let status = response.status();
            let bytes = Limited::new(response.into_body(), 1024 * 1024)
                .collect()
                .await
                .map_err(anyhow::Error::from_boxed)
                .context("read HTTP response (1 MiB limit)")?
                .to_bytes();
            println!("{status}\n{}", String::from_utf8_lossy(&bytes));
            ensure!(status.is_success(), "HTTP request failed: {status}");
            while worker.reactor.socket_count() != 0 {
                tokio::task::yield_now().await;
            }
            Ok(())
        }
    })
}
