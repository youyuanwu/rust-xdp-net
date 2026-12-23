//! Queue-local echo servers on a dedicated interface, never the host's uplink.

use std::{io, net::Ipv4Addr, num::NonZeroU32, thread};

use anyhow::{Context, Result};
use clap::{Parser, ValueEnum};
use futures_util::io::{AsyncReadExt, AsyncWriteExt};
use signal_hook::{
    consts::{SIGINT, SIGTERM},
    iterator::Signals,
};
use smoltcp::wire::Ipv4Cidr;
use tokio::task::JoinSet;
use xdp_net::{
    PollMode, WorkerContext, XdpApp, XdpMode,
    tcp::{TcpListener, TcpOptions, TcpStream},
};

#[derive(Clone, Copy, ValueEnum)]
enum Mode {
    Generic,
    Native,
}

#[derive(Clone, Copy, ValueEnum)]
enum Polling {
    Busy,
    Interrupt,
    Adaptive,
}

#[derive(Parser)]
#[command(about = "Echo TCP until Ctrl+C on a dedicated interface (never the host uplink)")]
struct Args {
    /// Dedicated interface; the service IP must not be assigned to Linux
    interface: String,
    /// RX queue IDs; multiple queues require queue 0 and ARP ingress on queue 0
    #[arg(long, value_delimiter = ',', default_value = "0")]
    queues: Vec<u32>,
    /// XDP attachment mode; no automatic fallback (both use AF_XDP copy mode)
    #[arg(long, value_enum, default_value = "generic")]
    mode: Mode,
    /// Worker scheduling (independent of XDP attachment mode)
    #[arg(long, value_enum, default_value = "busy")]
    poll_mode: Polling,
    /// Consecutive idle rounds before waiting in adaptive mode
    #[arg(
        long,
        requires = "poll_mode",
        default_value_if("poll_mode", "adaptive", "64")
    )]
    idle_poll_threshold: Option<NonZeroU32>,
    /// Userspace IPv4 address and prefix
    #[arg(long, default_value = "192.0.2.2/24", value_parser = parse_address)]
    address: Ipv4Cidr,
    /// Optional on-link IPv4 gateway for off-subnet peers
    #[arg(long)]
    gateway: Option<Ipv4Addr>,
    /// TCP listening port
    #[arg(long, default_value_t = 8000, value_parser = clap::value_parser!(u16).range(1..))]
    port: u16,
}

fn parse_address(value: &str) -> Result<Ipv4Cidr, String> {
    let cidr: Ipv4Cidr = value
        .parse()
        .map_err(|_| "expected an IPv4 CIDR such as 192.0.2.2/24")?;
    let address = cidr.address();
    if address.is_unspecified()
        || address.is_multicast()
        || address.is_broadcast()
        || address.is_loopback()
    {
        return Err("expected a unicast, non-loopback service address".into());
    }
    Ok(cidr)
}

fn main() -> Result<()> {
    let args = Args::parse();
    let mode = match args.mode {
        Mode::Generic => XdpMode::Generic,
        Mode::Native => XdpMode::Native,
    };
    let polling = match (args.poll_mode, args.idle_poll_threshold) {
        (Polling::Busy, None) => PollMode::Busy,
        (Polling::Interrupt, None) => PollMode::Interrupt,
        (Polling::Adaptive, Some(idle_poll_threshold)) => PollMode::Adaptive {
            idle_poll_threshold,
        },
        _ => anyhow::bail!("--idle-poll-threshold requires --poll-mode adaptive"),
    };
    let mut app = XdpApp::new(args.interface, args.address)
        .queues(args.queues)
        .poll_mode(polling)
        .mode(mode);
    if let Some(gateway) = args.gateway {
        app = app.gateway(gateway);
    }
    let shutdown = app.shutdown_handle();
    let mut signals = Signals::new([SIGINT, SIGTERM])?;
    let signal_handle = signals.handle();
    thread::scope(|scope| {
        let monitor = scope.spawn(move || {
            if signals.forever().next().is_some() {
                shutdown.request();
            }
        });
        let result = app.run(|worker| serve(worker, args.port));
        signal_handle.close();
        monitor
            .join()
            .map_err(|panic| anyhow::anyhow!("signal thread panicked: {panic:?}"))?;
        result
    })
}

async fn serve(worker: WorkerContext, port: u16) -> Result<()> {
    let mut listener = TcpListener::bind(&worker.reactor, port, 8, TcpOptions::default())?;
    let mut tasks = JoinSet::new();
    println!(
        "Queue {} listening on port {port}; Ctrl+C to stop",
        worker.queue_id
    );
    loop {
        tokio::select! {
            result = tasks.join_next(), if !tasks.is_empty() => {
                result.context("missing echo task")?.context("echo task panicked")?;
            }
            stream = listener.accept(), if tasks.len() < 32 && worker.reactor.socket_count() < 40 => {
                let stream = stream?;
                let peer = stream.peer_addr()?;
                let queue = worker.queue_id;
                tasks.spawn_local(async move {
                    if let Err(error) = echo(stream).await {
                        eprintln!("queue {queue}, peer {peer}: {error}");
                    }
                });
            }
        }
    }
}

async fn echo(mut stream: TcpStream) -> io::Result<()> {
    let mut buffer = [0; 4096];
    loop {
        let length = stream.read(&mut buffer).await?;
        if length == 0 {
            stream.close().await?;
            break;
        }
        stream.write_all(&buffer[..length]).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_addresses_ports_modes_and_queues_are_rejected() {
        for (option, value) in [
            ("--address", "::1/64"),
            ("--address", "192.0.2.2/33"),
            ("--address", "0.0.0.0/24"),
            ("--port", "0"),
            ("--mode", "fallback"),
            ("--poll-mode", "fallback"),
            ("--queues", "bad"),
        ] {
            assert!(
                Args::try_parse_from(["tcp_echo_server", "server0", option, value]).is_err(),
                "accepted {option} {value}"
            );
        }
    }
}
