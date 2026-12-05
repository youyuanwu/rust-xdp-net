//! Privileged AF_XDP integration-test support.
//!
//! Reusable topology, server, capture, and peer helpers for the integration tests.
//! They require root/network privileges; use the prebuilt nextest archive runner.

mod async_tcp;
pub mod capture;
pub mod http;
pub mod multi_queue;
mod packet;
pub mod packets;
pub mod peer;

use anyhow::{Context, Result, ensure};
use capture::Capture;
use nix::{
    sched::{CloneFlags, setns},
    unistd::Uid,
};
use serde_json::Value;
use std::{
    fs::File,
    future::Future,
    net::Ipv4Addr,
    sync::{
        atomic::{AtomicU64, Ordering},
        mpsc::{self, Receiver, Sender},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use xdp_net::{ShutdownHandle, WorkerContext, XdpApp};

pub const CLIENT: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 1);
pub const SERVER: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 2);
pub const ROUTED_PEER: Ipv4Addr = Ipv4Addr::new(198, 51, 100, 2);
pub const MIB: usize = 1024 * 1024;
static NEXT_ID: AtomicU64 = AtomicU64::new(0);

pub fn command(program: &str, args: &[&str]) -> Result<String> {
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

fn disable_offloads(namespace: &str, interface: &str) -> Result<()> {
    command(
        "ip",
        &[
            "netns", "exec", namespace, "ethtool", "-K", interface, "tx", "off", "tso", "off",
            "gso", "off", "gro", "off",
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
    Ok(())
}

fn check_queues(namespace: &str, interface: &str, queues: u32) -> Result<()> {
    let links: Vec<Value> = serde_json::from_str(&command(
        "ip",
        &[
            "-j", "-d", "-n", namespace, "link", "show", "dev", interface,
        ],
    )?)?;
    let link = links.first().context("missing veth link information")?;
    ensure!(
        link["num_tx_queues"] == queues && link["num_rx_queues"] == queues,
        "{interface}: unexpected queue counts: {link}"
    );
    Ok(())
}

struct NamespaceGuard(Option<File>);

struct StopAppOnDrop(ShutdownHandle);

impl Drop for StopAppOnDrop {
    fn drop(&mut self) {
        self.0.request();
    }
}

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

fn run_in_namespace<T: Send>(namespace: &str, run: impl FnOnce() -> Result<T> + Send) -> Result<T> {
    thread::scope(|scope| {
        scope
            .spawn(move || {
                let _entered = NamespaceGuard::enter(namespace)?;
                run()
            })
            .join()
            .map_err(|panic| anyhow::anyhow!("network worker panicked: {panic:?}"))?
    })
}

pub struct Network {
    namespaces: Vec<String>,
    entered: Option<NamespaceGuard>,
    capture: Option<Capture>,
    server: String,
    peer: Option<String>,
}

impl Network {
    pub fn new(raw: bool) -> Result<Self> {
        Self::create(raw, 1)
    }

    fn create(raw: bool, queues: u32) -> Result<Self> {
        ensure!(
            Uid::effective().is_root(),
            "use cargo run -p xtask; only compiled integration tests need sudo"
        );
        let mut network = Self {
            namespaces: vec![],
            entered: None,
            capture: None,
            server: String::new(),
            peer: None,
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
            let queues_string = queues.to_string();
            command(
                "ip",
                &[
                    "-n",
                    &client,
                    "link",
                    "add",
                    "xdp-tx",
                    "numtxqueues",
                    &queues_string,
                    "numrxqueues",
                    &queues_string,
                    "type",
                    "veth",
                    "peer",
                    "name",
                    "xdp-rx",
                    "numtxqueues",
                    &queues_string,
                    "numrxqueues",
                    &queues_string,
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
                if queues > 1 {
                    disable_offloads(&client, name)?;
                    check_queues(&client, name, queues)?;
                }
            }
        } else {
            let queues_string = queues.to_string();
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
                    "numtxqueues",
                    &queues_string,
                    "numrxqueues",
                    &queues_string,
                    "type",
                    "veth",
                    "peer",
                    "name",
                    "server0",
                    "numtxqueues",
                    &queues_string,
                    "numrxqueues",
                    &queues_string,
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
                disable_offloads(namespace, interface)?;
                check_queues(namespace, interface, queues)?;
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

    fn create_routed(queues: u32) -> Result<Self> {
        ensure!(
            matches!(queues, 1 | 2),
            "routed fixture supports one or two queues"
        );
        let mut network = Self::create(false, queues)?;
        let router = network.namespaces[0].clone();
        let peer = format!("{router}-peer");
        command("ip", &["netns", "add", &peer])?;
        network.namespaces.push(peer.clone());
        command(
            "ip",
            &[
                "-n", &router, "link", "add", "router0", "type", "veth", "peer", "name", "peer0",
                "netns", &peer,
            ],
        )?;
        for (namespace, interface, mac, address) in [
            (
                router.as_str(),
                "router0",
                "02:00:00:00:01:01",
                "198.51.100.1/24",
            ),
            (
                peer.as_str(),
                "peer0",
                "02:00:00:00:01:02",
                "198.51.100.2/24",
            ),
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
            disable_offloads(namespace, interface)?;
            command(
                "ip",
                &["-n", namespace, "addr", "add", address, "dev", interface],
            )?;
        }
        command(
            "ip",
            &[
                "-n",
                &peer,
                "route",
                "add",
                "192.0.2.0/24",
                "via",
                "198.51.100.1",
                "dev",
                "peer0",
            ],
        )?;
        command(
            "ip",
            &[
                "netns",
                "exec",
                &router,
                "sysctl",
                "-w",
                "net.ipv4.ip_forward=1",
            ],
        )?;
        ensure!(
            command(
                "ip",
                &[
                    "netns",
                    "exec",
                    &router,
                    "sysctl",
                    "-n",
                    "net.ipv4.ip_forward"
                ],
            )?
            .trim()
                == "1",
            "isolated router did not enable IPv4 forwarding"
        );
        network.peer = Some(peer);
        Ok(network)
    }

    pub fn capture(&self) -> &Capture {
        self.capture.as_ref().expect("TCP topology has capture")
    }

    pub fn namespace_names(&self) -> &[String] {
        &self.namespaces
    }

    pub fn run(&self, mode: Mode) -> Result<()> {
        self.run_in_server(|| async_tcp::run(mode, None))
            .map(|_| ())
    }

    /// Run a callback on a thread in the isolated server namespace and join it.
    pub fn run_in_server<T: Send>(&self, run: impl FnOnce() -> Result<T> + Send) -> Result<T> {
        run_in_namespace(&self.server, run)
    }

    /// Run a Linux peer behind the test-owned router, outside the XDP subnet.
    pub fn run_in_peer<T: Send>(&self, run: impl FnOnce() -> Result<T> + Send) -> Result<T> {
        run_in_namespace(
            self.peer
                .as_deref()
                .context("topology has no routed peer")?,
            run,
        )
    }

    /// Run the public application runner beside a Linux peer, stopping it on peer
    /// errors or panic and preserving both peer and runner failures.
    pub fn with_app<F, Fut>(
        &self,
        app: XdpApp,
        factory: F,
        peer: impl FnOnce(&ShutdownHandle) -> Result<()>,
    ) -> Result<()>
    where
        F: Fn(WorkerContext) -> Fut + Send + Sync,
        Fut: Future<Output = Result<()>>,
    {
        let shutdown = app.shutdown_handle();
        thread::scope(|scope| {
            let task = scope.spawn(|| self.run_in_server(|| app.run(factory)));
            let _stop = StopAppOnDrop(shutdown.clone());
            let result = peer(&shutdown);
            if result.is_err() {
                shutdown.request();
            }
            let deadline = Instant::now() + Duration::from_secs(3);
            while !task.is_finished() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(1));
            }
            let finished = task.is_finished();
            if !finished {
                shutdown.request();
            }
            let worker = task
                .join()
                .map_err(|panic| anyhow::anyhow!("runner thread panicked: {panic:?}"))?;
            match (result, worker) {
                (Err(peer), Err(worker)) => {
                    Err(worker.context(format!("peer also failed: {peer:#}")))
                }
                (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
                (Ok(()), Ok(())) => {
                    ensure!(
                        finished,
                        "XdpApp did not finish after its applications or shutdown request"
                    );
                    Ok(())
                }
            }
        })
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

pub fn topology(raw: bool, test: impl FnOnce(&Network) -> Result<()>) -> Result<()> {
    with_network(Network::new(raw)?, test)
}

pub fn multi_queue_topology(test: impl FnOnce(&Network) -> Result<()>) -> Result<()> {
    with_network(Network::create(true, 2)?, test)
}

pub fn multi_queue_tcp_topology(test: impl FnOnce(&Network) -> Result<()>) -> Result<()> {
    with_network(Network::create(false, 2)?, test)
}

pub fn routed_tcp_topology(queues: u32, test: impl FnOnce(&Network) -> Result<()>) -> Result<()> {
    with_network(Network::create_routed(queues)?, test)
}

fn with_network(mut network: Network, test: impl FnOnce(&Network) -> Result<()>) -> Result<()> {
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
pub enum Event {
    Ready,
    ReadCancelled,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Report {
    pub accepted: usize,
    pub closed: usize,
    pub resets: usize,
}

pub struct Server {
    stop: Option<Sender<()>>,
    events: Receiver<Event>,
    thread: Option<JoinHandle<Result<Report>>>,
    report: Option<Report>,
    managed: bool,
}

impl Server {
    pub fn start(network: &Network, mode: Mode) -> Result<Self> {
        let namespace = network.server.clone();
        let (stop, stopped) = mpsc::channel();
        let (events, received) = mpsc::channel();
        let task = thread::spawn(move || {
            let _entered = NamespaceGuard::enter(&namespace)?;
            let control = Some(Control {
                events,
                stop: stopped,
            });
            async_tcp::run(mode, control)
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

    pub fn event(&self, expected: Event) -> Result<()> {
        ensure!(
            self.events.recv_timeout(Duration::from_secs(5))? == expected,
            "unexpected server event"
        );
        Ok(())
    }

    pub fn finish(&mut self) -> Result<Report> {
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
