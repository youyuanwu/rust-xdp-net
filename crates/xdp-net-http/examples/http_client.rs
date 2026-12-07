//! Run on a dedicated interface; never use the host's uplink.

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use clap::{Parser, ValueEnum};
use http_body_util::{BodyExt, Empty, Limited};
use hyper::{Request, Response, Uri};
use smoltcp::wire::Ipv4Cidr;
use xdp_net::XdpApp;
use xdp_net_http::{
    ClientConfig, ConnectionPool, HttpVersion, PoolConfig, TcpConnector, Transport, XdpHttpClient,
};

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
    /// Absolute URI with a literal IPv4 host (HTTPS requires the openssl feature)
    uri: Uri,
    #[arg(long, value_enum, default_value = "http1")]
    protocol: Protocol,
    /// Reuse worker-local connections instead of dialing each request
    #[arg(long)]
    pool: bool,
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..))]
    requests: u32,
    #[arg(long)]
    gateway: Option<std::net::Ipv4Addr>,
    /// PEM CA file; otherwise OpenSSL's system trust roots are used
    #[cfg(feature = "openssl")]
    #[arg(long)]
    ca: Option<std::path::PathBuf>,
    /// Certificate name/SNI for HTTPS, independent of the literal dialing IP
    #[cfg(feature = "openssl")]
    #[arg(long)]
    tls_server_name: Option<String>,
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    let args = Args::parse();
    #[cfg(feature = "openssl")]
    let tls = if args.uri.scheme_str() == Some("https") {
        let mut connector = openssl::ssl::SslConnector::builder(openssl::ssl::SslMethod::tls())?;
        if let Some(ca) = &args.ca {
            connector.set_ca_file(ca)?;
        }
        let name = args
            .tls_server_name
            .clone()
            .or_else(|| args.uri.host().map(str::to_owned))
            .context("HTTPS URI needs a host")?;
        Some(xdp_net_http::tls::TlsConnector::new(
            connector.build(),
            name,
        )?)
    } else {
        ensure!(
            args.ca.is_none() && args.tls_server_name.is_none(),
            "TLS options require an HTTPS URI"
        );
        None
    };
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
        #[cfg(feature = "openssl")]
        let tls = tls.clone();
        async move {
            let config = ClientConfig {
                http_version: match args.protocol {
                    Protocol::Http1 => HttpVersion::Http1,
                    #[cfg(feature = "http2")]
                    Protocol::Http2 => HttpVersion::Http2,
                },
                ..ClientConfig::default()
            };
            let run = async {
                #[cfg(feature = "openssl")]
                if let Some(tls) = tls {
                    let transport = xdp_net_http::tls::TlsTransport::new(
                        worker.reactor.clone(),
                        config.tcp,
                        tls,
                    );
                    return requests(
                        transport,
                        config.http_version,
                        uri,
                        args.pool,
                        args.requests,
                    )
                    .await;
                }
                requests(
                    TcpConnector::new(worker.reactor.clone(), config.tcp),
                    config.http_version,
                    uri,
                    args.pool,
                    args.requests,
                )
                .await
            };
            run.await?;
            while worker.reactor.socket_count() != 0 {
                tokio::task::yield_now().await;
            }
            Ok(())
        }
    })
}

async fn requests<C: Transport>(
    transport: C,
    version: HttpVersion,
    uri: Uri,
    pooled: bool,
    count: u32,
) -> Result<()>
where
    C::Error: std::error::Error + Send + Sync + 'static,
{
    if pooled {
        let pool = ConnectionPool::with_transport(transport, version, PoolConfig::default())?;
        for _ in 0..count {
            let request = Request::get(uri.clone()).body(Empty::<Bytes>::new())?;
            display_response(pool.request(request).await.context("pooled HTTP GET")?).await?;
        }
        pool.clear();
    } else {
        let client = XdpHttpClient::with_transport(transport, version);
        for _ in 0..count {
            let request = Request::get(uri.clone()).body(Empty::<Bytes>::new())?;
            display_response(client.request(request).await.context("HTTP GET")?).await?;
        }
    }
    Ok(())
}

async fn display_response<B>(response: Response<B>) -> Result<()>
where
    B: hyper::body::Body<Data = Bytes>,
    B::Error: Into<xdp_net_http::BoxError>,
{
    let status = response.status();
    let bytes = Limited::new(response.into_body(), 1024 * 1024)
        .collect()
        .await
        .map_err(anyhow::Error::from_boxed)
        .context("read HTTP response (1 MiB limit)")?
        .to_bytes();
    println!("{status}\n{}", String::from_utf8_lossy(&bytes));
    ensure!(status.is_success(), "HTTP request failed: {status}");
    Ok(())
}
