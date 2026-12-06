//! Run on a dedicated interface; never use the host's uplink.

use std::thread;

use anyhow::{Context, Result};
use axum::{Router, body::Bytes, extract::DefaultBodyLimit, routing::post};
use clap::Parser;
use signal_hook::{
    consts::{SIGINT, SIGTERM},
    iterator::Signals,
};
use smoltcp::wire::Ipv4Cidr;
use tokio::sync::watch;
use xdp_net::{
    XdpApp,
    tcp::{TcpListener, TcpOptions},
};

#[derive(Parser)]
#[command(about = "Axum echo over AF_XDP on a dedicated interface (never the host uplink)")]
struct Args {
    interface: String,
    /// Userspace IPv4 address/prefix; do not assign this address to Linux
    #[arg(long, default_value = "192.0.2.2/24")]
    address: String,
    #[arg(long, default_value_t = 8000, value_parser = clap::value_parser!(u16).range(1..))]
    port: u16,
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
    let (stop, shutdown) = watch::channel(false);
    let mut signals = Signals::new([SIGINT, SIGTERM])?;
    let signal_handle = signals.handle();
    thread::scope(|scope| {
        let monitor = scope.spawn(move || -> Result<()> {
            if signals.forever().next().is_some() {
                stop.send(true).context("HTTP shutdown receiver dropped")?;
            }
            Ok(())
        });
        let result = app.run(move |worker| {
            let mut shutdown = shutdown.clone();
            async move {
                let listener =
                    TcpListener::bind(&worker.reactor, args.port, 8, TcpOptions::default())?;
                let router = Router::new()
                    .route("/echo", post(|bytes: Bytes| async move { bytes }))
                    .layer(DefaultBodyLimit::max(1024 * 1024));
                println!("POST /echo on port {}; Ctrl+C to drain HTTP", args.port);
                xdp_net_http::axum::serve(listener, router)
                    .http1_half_close(true)
                    .with_graceful_shutdown(async move {
                        shutdown
                            .wait_for(|stopped| *stopped)
                            .await
                            .expect("signal thread dropped without shutdown");
                    })
                    .await
                    .context("axum server")?;
                while worker.reactor.socket_count() != 0 {
                    tokio::task::yield_now().await;
                }
                Ok(())
            }
        });
        signal_handle.close();
        monitor
            .join()
            .map_err(|panic| anyhow::anyhow!("signal thread panicked: {panic:?}"))??;
        result
    })
}
