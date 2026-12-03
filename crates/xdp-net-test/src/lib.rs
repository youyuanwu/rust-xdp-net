//! Privileged AF_XDP integration-test support.
//!
//! Case helpers exercise `xdp-net` against isolated raw-packet or Linux TCP peers.
//! They require root/network privileges; use the prebuilt nextest archive runner.

mod async_tcp;
mod capture;
mod http;
mod packet;
mod packets;
mod peer;
mod sync_tcp;

use anyhow::{Context, Result, ensure};
use capture::Capture;
use nix::{
    sched::{CloneFlags, setns},
    unistd::Uid,
};
use serde_json::Value;
use std::{
    fs::File,
    io::{Read, Write},
    net::{Ipv4Addr, Shutdown, TcpListener},
    sync::{
        atomic::{AtomicU64, Ordering},
        mpsc::{self, Receiver, Sender},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

pub const CLIENT: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 1);
pub const SERVER: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 2);
pub const MIB: usize = 1024 * 1024;
static NEXT_ID: AtomicU64 = AtomicU64::new(0);

fn command(program: &str, args: &[&str]) -> Result<String> {
    let output = std::process::Command::new("timeout")
        .args(["--signal=TERM", "--kill-after=2s", "10s", program])
        .args(args)
        .output()
        .with_context(|| format!("run {program} {args:?}"))?;
    ensure!(
        output.status.success(),
        "{program} {args:?}: {}: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(String::from_utf8(output.stdout)?)
}

struct NamespaceGuard(Option<File>);

impl NamespaceGuard {
    fn enter(name: &str) -> Result<Self> {
        let original = File::open("/proc/thread-self/ns/net")?;
        setns(
            File::open(format!("/var/run/netns/{name}"))?,
            CloneFlags::CLONE_NEWNET,
        )?;
        Ok(Self(Some(original)))
    }

    fn restore(&mut self) -> Result<()> {
        if let Some(original) = &self.0 {
            setns(original, CloneFlags::CLONE_NEWNET)
                .context("restore test thread network namespace")?;
            self.0 = None;
        }
        Ok(())
    }
}

impl Drop for NamespaceGuard {
    fn drop(&mut self) {
        if let Err(error) = self.restore() {
            eprintln!("namespace restoration failed: {error:#}");
            if !thread::panicking() {
                panic!("namespace restoration failed");
            }
        }
    }
}

struct Network {
    namespaces: Vec<String>,
    entered: Option<NamespaceGuard>,
    capture: Option<Capture>,
    server: String,
}

impl Network {
    fn new(raw: bool) -> Result<Self> {
        ensure!(
            Uid::effective().is_root(),
            "use cargo run -p xtask; only compiled integration tests need sudo"
        );
        let mut network = Self {
            namespaces: vec![],
            entered: None,
            capture: None,
            server: String::new(),
        };
        let run_id =
            std::env::var("RUST_XDP_TEST_RUN").unwrap_or_else(|_| std::process::id().to_string());
        let prefix = format!(
            "xdp-rust-{run_id}-{}-{}",
            std::process::id(),
            NEXT_ID.fetch_add(1, Ordering::SeqCst)
        );
        let client = format!("{prefix}-client");
        command("ip", &["netns", "add", &client])?;
        network.namespaces.push(client.clone());
        if raw {
            command(
                "ip",
                &[
                    "-n", &client, "link", "add", "xdp-tx", "type", "veth", "peer", "name",
                    "xdp-rx",
                ],
            )?;
            for (name, mac) in [
                ("xdp-tx", "02:00:00:00:00:01"),
                ("xdp-rx", "02:00:00:00:00:02"),
            ] {
                command(
                    "ip",
                    &[
                        "-n",
                        &client,
                        "link",
                        "set",
                        name,
                        "addrgenmode",
                        "none",
                        "address",
                        mac,
                        "up",
                    ],
                )?;
            }
        } else {
            network.server = format!("{prefix}-server");
            command("ip", &["netns", "add", &network.server])?;
            network.namespaces.push(network.server.clone());
            command(
                "ip",
                &[
                    "-n",
                    &client,
                    "link",
                    "add",
                    "client0",
                    "type",
                    "veth",
                    "peer",
                    "name",
                    "server0",
                    "netns",
                    &network.server,
                ],
            )?;
            for (namespace, interface, mac) in [
                (client.as_str(), "client0", "02:00:00:00:00:01"),
                (network.server.as_str(), "server0", "02:00:00:00:00:02"),
            ] {
                command(
                    "ip",
                    &[
                        "-n",
                        namespace,
                        "link",
                        "set",
                        interface,
                        "addrgenmode",
                        "none",
                        "address",
                        mac,
                        "up",
                    ],
                )?;
                command(
                    "ip",
                    &[
                        "netns", "exec", namespace, "ethtool", "-K", interface, "tx", "off", "tso",
                        "off", "gso", "off", "gro", "off",
                    ],
                )?;
                let features = command(
                    "ip",
                    &["netns", "exec", namespace, "ethtool", "-k", interface],
                )?;
                for feature in [
                    "tx-checksumming",
                    "tcp-segmentation-offload",
                    "generic-segmentation-offload",
                    "generic-receive-offload",
                ] {
                    ensure!(
                        features
                            .lines()
                            .any(|line| line == format!("{feature}: off")
                                || line == format!("{feature}: off [fixed]")),
                        "{interface}: required offload {feature} remains enabled"
                    );
                }
            }
            command(
                "ip",
                &[
                    "-n",
                    &client,
                    "addr",
                    "add",
                    "192.0.2.1/24",
                    "dev",
                    "client0",
                ],
            )?;
            let addresses: Value = serde_json::from_str(&command(
                "ip",
                &["-j", "-n", &network.server, "address", "show"],
            )?)?;
            ensure!(
                !addresses.to_string().contains("192.0.2.2"),
                "server address exists in the kernel"
            );
        }
        network.entered = Some(NamespaceGuard::enter(&client)?);
        if !raw {
            network.capture = Some(Capture::start()?);
        }
        Ok(network)
    }

    fn capture(&self) -> &Capture {
        self.capture.as_ref().expect("TCP topology has capture")
    }

    fn finish(&mut self) -> Result<()> {
        let mut errors = Vec::new();
        if let Some(mut capture) = self.capture.take()
            && let Err(error) = capture.finish()
        {
            errors.push(format!("capture: {error:#}"));
        }
        if let Some(mut entered) = self.entered.take() {
            if let Err(error) = entered.restore() {
                errors.push(format!("{error:#}"));
            }
            drop(entered);
        }
        for namespace in self.namespaces.drain(..).rev() {
            if let Err(error) = command("ip", &["netns", "delete", &namespace]) {
                errors.push(format!("{namespace}: {error:#}"));
            }
        }
        ensure!(
            errors.is_empty(),
            "test cleanup failed: {}",
            errors.join("; ")
        );
        Ok(())
    }
}

impl Drop for Network {
    fn drop(&mut self) {
        if let Err(error) = self.finish() {
            eprintln!("{error:#}");
            if !thread::panicking() {
                panic!("network cleanup failed");
            }
        }
    }
}

fn topology(raw: bool, test: impl FnOnce(&Network) -> Result<()>) -> Result<()> {
    let mut network = Network::new(raw)?;
    let result = test(&network);
    let cleanup = network.finish();
    match (result, cleanup) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
        (Err(error), Err(cleanup)) => {
            Err(error.context(format!("cleanup also failed: {cleanup:#}")))
        }
    }
}

#[derive(Clone, Copy)]
pub enum Backend {
    Sync,
    Async,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Serve,
    Http,
    Connect,
    Timeout,
    Cancel,
    ReadCancel,
    Shutdown,
}

struct Control {
    events: Sender<Event>,
    stop: Receiver<()>,
}

#[derive(Debug, PartialEq, Eq)]
enum Event {
    Ready,
    ReadCancelled,
}

#[derive(Clone, Copy, Debug, Default)]
struct Report {
    accepted: usize,
    closed: usize,
    resets: usize,
}

fn run(backend: Backend, mode: Mode) -> Result<Report> {
    match backend {
        Backend::Sync => sync_tcp::run(mode, None),
        Backend::Async => async_tcp::run(mode, None),
    }
}

struct Server {
    stop: Option<Sender<()>>,
    events: Receiver<Event>,
    thread: Option<JoinHandle<Result<Report>>>,
    report: Option<Report>,
    managed: bool,
}

impl Server {
    fn start(network: &Network, backend: Backend, mode: Mode) -> Result<Self> {
        let namespace = network.server.clone();
        let (stop, stopped) = mpsc::channel();
        let (events, received) = mpsc::channel();
        let task = thread::spawn(move || {
            let _entered = NamespaceGuard::enter(&namespace)?;
            let control = Some(Control {
                events,
                stop: stopped,
            });
            match backend {
                Backend::Sync => sync_tcp::run(mode, control),
                Backend::Async => async_tcp::run(mode, control),
            }
        });
        let mut server = Self {
            stop: Some(stop),
            events: received,
            thread: Some(task),
            report: None,
            managed: matches!(mode, Mode::Serve | Mode::Http),
        };
        if let Err(error) = server.event(Event::Ready) {
            server.stop.take();
            let finished = server.finish();
            return Err(error.context(format!("server exited: {finished:?}")));
        }
        Ok(server)
    }

    fn event(&self, expected: Event) -> Result<()> {
        ensure!(
            self.events.recv_timeout(Duration::from_secs(5))? == expected,
            "unexpected server event"
        );
        Ok(())
    }

    fn finish(&mut self) -> Result<Report> {
        if let Some(report) = self.report {
            return Ok(report);
        }
        let send = if self.managed {
            self.stop.take().map(|stop| stop.send(()))
        } else {
            None
        };
        let report = self
            .thread
            .take()
            .context("server already joined")?
            .join()
            .map_err(|panic| anyhow::anyhow!("server thread panicked: {panic:?}"))??;
        if let Some(send) = send {
            send.context("server stopped before shutdown request")?;
        }
        self.report = Some(report);
        Ok(report)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if self.thread.is_some()
            && let Err(error) = self.finish()
        {
            eprintln!("server shutdown failed: {error:#}");
            if !thread::panicking() {
                panic!("server shutdown failed");
            }
        }
    }
}

pub fn raw(stress: bool) -> Result<()> {
    topology(true, |_| packets::run("xdp-tx", "xdp-rx", stress))
}

pub fn http1_keep_alive() -> Result<()> {
    topology(false, |network| {
        let mut server = Server::start(network, Backend::Async, Mode::Http)?;
        http::keep_alive()?;
        let report = server.finish()?;
        ensure!(
            report.accepted == 1 && report.closed == 1 && report.resets == 0,
            "HTTP keep-alive connection accounting mismatch: {report:?}"
        );
        network.capture().wait(|stats| stats.zero_windows > 0)?;
        Ok(())
    })
}

pub fn http1_concurrent() -> Result<()> {
    topology(false, |network| {
        let mut server = Server::start(network, Backend::Async, Mode::Http)?;
        http::concurrent()?;
        let report = server.finish()?;
        ensure!(
            report.accepted == 8 && report.closed == 8 && report.resets == 0,
            "HTTP concurrent connection accounting mismatch: {report:?}"
        );
        network.capture().wait(|stats| stats.tcp_packets > 0)?;
        Ok(())
    })
}

pub enum Scenario {
    Arp,
    Exact,
    Sequential,
    Concurrent,
    Paused,
    Reset,
    Delay,
    AckLoss,
    Flood,
}

pub fn echo_case(backend: Backend, scenario: Scenario) -> Result<()> {
    topology(false, |network| {
        let mut server = Server::start(network, backend, Mode::Serve)?;
        match scenario {
            Scenario::Arp => {
                ensure!(
                    !command("ip", &["neigh", "show", "dev", "client0"])?.contains("192.0.2.2"),
                    "prepopulated ARP"
                );
                peer::ping()?;
                ensure!(
                    command("ip", &["neigh", "show", "dev", "client0"])?
                        .contains("02:00:00:00:00:02"),
                    "ARP resolution failed"
                );
                network
                    .capture()
                    .wait(|stats| stats.arp_requests > 0 && stats.arp_replies > 0)?;
            }
            Scenario::Exact => {
                for (size, chunk) in [(128, 13), (1460, 1460), (MIB, 4096)] {
                    let data: Vec<_> = (0..size).map(|offset| offset as u8).collect();
                    peer::transfer(&data, chunk, false)?;
                }
            }
            Scenario::Sequential => {
                for index in 0..100 {
                    peer::transfer(
                        format!("connection-{index}:{}", "x".repeat(128)).as_bytes(),
                        13,
                        false,
                    )?;
                }
                let report = server.finish()?;
                ensure!(
                    report.accepted == 100 && report.closed == 100,
                    "connection churn mismatch: {report:?}"
                );
            }
            Scenario::Concurrent => thread::scope(|scope| -> Result<()> {
                let clients: Vec<_> = (0..8)
                    .map(|index| {
                        scope.spawn(move || peer::transfer(&vec![index; 65536], 4096, false))
                    })
                    .collect();
                let mut errors = Vec::new();
                for client in clients {
                    if let Err(error) = client
                        .join()
                        .map_err(|panic| anyhow::anyhow!("client panicked: {panic:?}"))?
                    {
                        errors.push(error);
                    }
                }
                ensure!(errors.is_empty(), "concurrent clients failed: {errors:?}");
                Ok(())
            })?,
            Scenario::Paused => {
                let before = network.capture().stats()?.zero_windows;
                peer::transfer(&vec![42; MIB], 4096, true)?;
                network
                    .capture()
                    .wait(|stats| stats.zero_windows > before)?;
            }
            Scenario::Reset => {
                let mut stream = peer::connect()?;
                stream.write_all(b"before-reset")?;
                let mut data = [0; 12];
                stream.read_exact(&mut data)?;
                ensure!(&data == b"before-reset", "incorrect echo before reset");
                capture::option(
                    &stream,
                    libc::SOL_SOCKET,
                    libc::SO_LINGER,
                    &libc::linger {
                        l_onoff: 1,
                        l_linger: 0,
                    },
                )?;
                drop(stream);
                peer::transfer(b"after-reset", 4096, false)?;
                ensure!(
                    server.finish()?.resets == 1,
                    "reset was not observed by the Rust server"
                );
            }
            Scenario::Delay => {
                let mut impairment = peer::Impairment::new("delay")?;
                let started = Instant::now();
                peer::transfer(b"delayed-kernel-egress", 4096, false)?;
                ensure!(
                    started.elapsed() >= Duration::from_millis(40) && impairment.stats()?.0 > 0,
                    "delay did not affect traffic"
                );
                impairment.finish()?;
            }
            Scenario::AckLoss => peer::ack_loss(network.capture())?,
            Scenario::Flood => peer::flood()?,
        }
        server.finish()?;
        Ok(())
    })
}

pub fn active_open(backend: Backend, defer_echo: bool) -> Result<()> {
    topology(false, |network| {
        let listener = TcpListener::bind((CLIENT, 8001))?;
        let linux = thread::spawn(move || peer::serve_linux(listener, defer_echo));
        let namespace = network.server.clone();
        let result = thread::spawn(move || {
            let _entered = NamespaceGuard::enter(&namespace)?;
            run(backend, Mode::Connect)
        })
        .join()
        .map_err(|panic| anyhow::anyhow!("active client panicked: {panic:?}"))?;
        let peer = linux
            .join()
            .map_err(|panic| anyhow::anyhow!("Linux peer panicked: {panic:?}"))?;
        result?;
        peer?;
        network.capture().wait(|stats| stats.tcp_packets > 0)?;
        Ok(())
    })
}

pub fn diagnostic(backend: Backend, mode: Mode) -> Result<()> {
    topology(false, |network| {
        let mut impairment = if matches!(mode, Mode::Timeout | Mode::Cancel) {
            Some(peer::Impairment::new("tcp")?)
        } else {
            None
        };
        let namespace = network.server.clone();
        thread::spawn(move || {
            let _entered = NamespaceGuard::enter(&namespace)?;
            run(backend, mode)
        })
        .join()
        .map_err(|panic| anyhow::anyhow!("diagnostic panicked: {panic:?}"))??;
        if let Some(impairment) = &mut impairment {
            ensure!(
                impairment.stats()?.1 > 0,
                "TCP blackhole dropped no replies"
            );
            impairment.finish()?;
        }
        Ok(())
    })
}

pub fn cancelled_read() -> Result<()> {
    topology(false, |network| {
        let mut server = Server::start(network, Backend::Async, Mode::ReadCancel)?;
        let mut peer = peer::connect()?;
        server.event(Event::ReadCancelled)?;
        peer.write_all(b"after-cancel")?;
        peer.shutdown(Shutdown::Write)?;
        let mut data = Vec::new();
        peer.read_to_end(&mut data)?;
        ensure!(
            data == b"after-cancel",
            "cancelled read consumed or corrupted bytes"
        );
        server.finish()?;
        Ok(())
    })
}

pub fn panic_cleanup() -> Result<()> {
    let original = std::fs::read_link("/proc/thread-self/ns/net")?;
    let mut names = Vec::new();
    let mut exercised = false;
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let network = Network::new(false).expect("create isolated cleanup probe");
        names.clone_from(&network.namespaces);
        let _server = Server::start(&network, Backend::Async, Mode::Serve)
            .expect("start cleanup probe server");
        peer::transfer(b"cleanup-after-panic", 4096, false).expect("verify cleanup probe traffic");
        exercised = true;
        panic!("deliberate integration cleanup probe");
    }));
    ensure!(
        exercised && result.is_err(),
        "cleanup probe did not reach its deliberate panic"
    );
    ensure!(
        std::fs::read_link("/proc/thread-self/ns/net")? == original,
        "test thread namespace was not restored"
    );
    for name in names {
        ensure!(
            !std::path::Path::new("/var/run/netns").join(&name).exists(),
            "panic leaked namespace {name}"
        );
    }
    Ok(())
}
