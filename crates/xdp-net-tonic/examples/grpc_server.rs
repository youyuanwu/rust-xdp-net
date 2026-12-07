//! Run on a dedicated interface; never use the host's uplink.

#[path = "support/xdp.echo.rs"]
mod protocol;
#[path = "support/server.rs"]
mod service;

use std::thread;

use anyhow::{Context, Result};
use clap::Parser;
use protocol::echo_server::EchoServer;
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
#[command(about = "gRPC echo over AF_XDP on a dedicated interface (never the host uplink)")]
struct Args {
    interface: String,
    /// Userspace IPv4 address/prefix; do not assign this address to Linux
    #[arg(long, default_value = "192.0.2.2/24")]
    address: String,
    #[arg(long, default_value_t = 50051, value_parser = clap::value_parser!(u16).range(1..))]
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
                stop.send(true).context("gRPC shutdown receiver dropped")?;
            }
            Ok(())
        });
        let result = app.run(move |worker| {
            let mut shutdown = shutdown.clone();
            async move {
                let listener =
                    TcpListener::bind(&worker.reactor, args.port, 8, TcpOptions::default())?;
                let service = EchoServer::new(service::EchoService)
                    .max_decoding_message_size(1024 * 1024 + 64)
                    .max_encoding_message_size(1024 * 1024 + 64);
                println!("gRPC echo on port {}; Ctrl+C to drain", args.port);
                xdp_net_tonic::serve(listener, xdp_net_tonic::Routes::new(service))
                    .with_graceful_shutdown(async move {
                        shutdown
                            .wait_for(|stopped| *stopped)
                            .await
                            .expect("signal thread dropped without shutdown");
                    })
                    .await
                    .context("gRPC server")?;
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
