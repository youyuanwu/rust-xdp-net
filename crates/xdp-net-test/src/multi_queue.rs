//! Deterministic two-queue raw, TCP, and UDP tests, not production RSS.
//!
//! Linux AF_PACKET peer -> TC-selected TX queue on xdp-tx -> veth ->
//! matching RX queue and AF_XDP socket on xdp-rx.
//!
//! The original probes poll both sockets on the test thread; [`Workers`] instead
//! constructs and drives each socket/UMEM on its own thread. Raw phases use
//! [`sender`] inside [`crate::multi_queue_topology`], changing steering only
//! between completed sends. TCP/UDP use [`TcpSteering`]/[`UdpSteering`] inside
//! [`crate::multi_queue_tcp_topology`] and the public XdpApp runner, retaining
//! fixed flow rules until every connection has closed. [`Workers::start_tcp_pause`]
//! is reserved for low-level reactor pause/resume tests.
//! The topology fixture owns the namespace and removes its links/qdiscs;
//! dropping the sockets releases their queue resources and libxdp references.

use std::{
    io,
    net::{Ipv4Addr, SocketAddrV4},
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use serde_json::Value;
use xdp_net::{MAX_PACKET_SIZE, PacketSocket};

use crate::{
    capture::RawSocket,
    command,
    packet::{Pattern, Verifier},
    packets::check_recovered,
};

mod tcp;
mod workers;
pub use tcp::TcpReport;
pub use workers::{WorkerReport, Workers};

/// Configure the Linux peer's two-band multiq qdisc and initial queue-zero filter.
///
/// Returns an AF_PACKET socket bound to xdp-tx; no packets are sent yet.
/// Only call inside the isolated topology, which owns these network changes.
pub fn sender() -> Result<RawSocket> {
    multiq("xdp-tx")?;
    add_steering(0)?;
    RawSocket::packet_on("xdp-tx")
}

fn multiq(interface: &str) -> Result<()> {
    command(
        "tc",
        &[
            "qdisc", "replace", "dev", interface, "root", "handle", "1:", "multiq",
        ],
    )?;
    // Older tc versions emit malformed JSON for multiq's band counts.
    let qdiscs = command("tc", &["qdisc", "show", "dev", interface])?;
    ensure!(
        qdiscs.lines().any(|line| {
            line.starts_with("qdisc multiq 1: root ")
                && line.split_whitespace().last() == Some("2/2")
        }),
        "two-band multiq qdisc missing: {qdiscs}"
    );
    Ok(())
}

/// Fixture-owned Linux TCP tuple rules, held stable until every flow is closed.
pub struct TcpSteering(FlowSteering);

impl TcpSteering {
    /// Steer ARP to queue zero and each declared client source port to its owner.
    pub fn new(flows: &[(u16, usize)]) -> Result<Self> {
        FlowSteering::install(Transport::Tcp, crate::CLIENT, flows, 8000, false).map(Self)
    }

    /// Steer Linux-server replies to declared userspace client ports.
    ///
    /// Install and verify these test-owned rules before any client sends a SYN.
    /// This is explicit veth placement, not hardware RSS.
    pub fn for_active_opens(service_port: u16, flows: &[(u16, usize)]) -> Result<Self> {
        Self::for_active_opens_from(crate::CLIENT, service_port, flows)
    }

    /// Match the remote TCP source address even when replies arrive via a router.
    pub fn for_active_opens_from(
        remote: Ipv4Addr,
        service_port: u16,
        flows: &[(u16, usize)],
    ) -> Result<Self> {
        FlowSteering::install(Transport::Tcp, remote, flows, service_port, true).map(Self)
    }

    /// Read back each installed queue action and its actual packet count.
    pub fn packets(&self) -> Result<Vec<u64>> {
        self.0.packets()
    }
}

/// Fixture-owned UDP service flows, stable until all datagrams are exchanged.
pub struct UdpSteering(FlowSteering);

impl UdpSteering {
    /// Steer ARP to queue zero and each declared client source port to its owner.
    pub fn new(service_port: u16, flows: &[(u16, usize)]) -> Result<Self> {
        Self::from_remote(crate::CLIENT, service_port, flows)
    }

    /// Match an off-subnet client even when its datagrams arrive via a router.
    pub fn from_remote(
        remote: Ipv4Addr,
        service_port: u16,
        flows: &[(u16, usize)],
    ) -> Result<Self> {
        FlowSteering::install(Transport::Udp, remote, flows, service_port, false).map(Self)
    }

    /// Install fixed-peer UDP reply rules before any userspace client sends.
    pub fn for_active_opens_from(
        remote: Ipv4Addr,
        service_port: u16,
        flows: &[(u16, usize)],
    ) -> Result<Self> {
        FlowSteering::install(Transport::Udp, remote, flows, service_port, true).map(Self)
    }

    /// Read back each installed queue action and its actual packet count.
    pub fn packets(&self) -> Result<Vec<u64>> {
        self.0.packets()
    }
}

/// Independent bit-by-bit full IPv4 reply-tuple RSS reference for TCP/UDP tests.
pub fn reference_reply_queue(
    key: &[u8],
    table: &[u32],
    local: SocketAddrV4,
    remote: SocketAddrV4,
) -> Result<u32> {
    ensure!(
        key.len() >= 16 && table.len().is_power_of_two(),
        "invalid RSS reference fixture"
    );
    let mut tuple = Vec::from(remote.ip().octets());
    tuple.extend(local.ip().octets());
    tuple.extend(remote.port().to_be_bytes());
    tuple.extend(local.port().to_be_bytes());
    let bit = |bytes: &[u8], index: usize| (bytes[index / 8] >> (7 - index % 8)) & 1;
    let mut hash = 0u32;
    for index in 0..96 {
        if bit(&tuple, index) != 0 {
            let mut window = 0;
            for offset in 0..32 {
                window = (window << 1) | u32::from(bit(key, index + offset));
            }
            hash ^= window;
        }
    }
    Ok(table[hash as usize & (table.len() - 1)])
}

#[derive(Clone, Copy)]
enum Transport {
    Tcp,
    Udp,
}

impl Transport {
    fn name(self) -> &'static str {
        match self {
            Self::Tcp => "TCP",
            Self::Udp => "UDP",
        }
    }

    fn ip_protocol(self) -> &'static str {
        match self {
            Self::Tcp => "6",
            Self::Udp => "17",
        }
    }
}

struct FlowSteering {
    flows: Vec<(u16, usize)>,
    transport: Transport,
}

impl FlowSteering {
    fn install(
        transport: Transport,
        remote: Ipv4Addr,
        flows: &[(u16, usize)],
        service_port: u16,
        replies: bool,
    ) -> Result<Self> {
        let protocol = transport.name();
        ensure!(service_port != 0, "{protocol} service port must be nonzero");
        ensure!(
            !flows.is_empty(),
            "{protocol} steering needs declared flows"
        );
        for (index, (port, queue)) in flows.iter().enumerate() {
            ensure!(
                *port != 0 && *queue < 2,
                "invalid {protocol} steering tuple"
            );
            ensure!(
                !flows[..index].iter().any(|(other, _)| other == port),
                "duplicate declared {protocol} port"
            );
        }
        multiq("client0")?;
        command(
            "tc",
            &[
                "filter",
                "add",
                "dev",
                "client0",
                "parent",
                "1:",
                "protocol",
                "arp",
                "pref",
                "1",
                "matchall",
                "action",
                "skbedit",
                "queue_mapping",
                "0",
            ],
        )?;
        let source_address = format!("{remote}/32");
        for (index, (port, queue)) in flows.iter().enumerate() {
            let (source, destination) = if replies {
                (service_port, *port)
            } else {
                (*port, service_port)
            };
            command(
                "tc",
                &[
                    "filter",
                    "add",
                    "dev",
                    "client0",
                    "parent",
                    "1:",
                    "protocol",
                    "ip",
                    "pref",
                    &(10 + index).to_string(),
                    "u32",
                    "match",
                    "ip",
                    "src",
                    &source_address,
                    "match",
                    "ip",
                    "dst",
                    "192.0.2.2/32",
                    "match",
                    "ip",
                    "protocol",
                    transport.ip_protocol(),
                    "0xff",
                    "match",
                    "ip",
                    "sport",
                    &source.to_string(),
                    "0xffff",
                    "match",
                    "ip",
                    "dport",
                    &destination.to_string(),
                    "0xffff",
                    "action",
                    "skbedit",
                    "queue_mapping",
                    &queue.to_string(),
                ],
            )?;
        }
        let steering = Self {
            flows: flows.to_vec(),
            transport,
        };
        steering.packets()?;
        Ok(steering)
    }

    /// Read back each installed queue action and its actual packet count.
    pub fn packets(&self) -> Result<Vec<u64>> {
        let protocol = self.transport.name();
        let filters: Vec<Value> = serde_json::from_str(&command(
            "tc",
            &[
                "-j", "-s", "filter", "show", "dev", "client0", "parent", "1:",
            ],
        )?)?;
        let counter = |pref: usize, queue: usize| -> Result<u64> {
            let action = filters
                .iter()
                .filter(|filter| filter["pref"].as_u64() == Some(pref as u64))
                .find_map(|filter| filter.get("options")?.get("actions")?.as_array()?.first())
                .with_context(|| {
                    format!("missing {protocol} steering preference {pref}: {filters:?}")
                })?;
            ensure!(
                action["kind"] == "skbedit"
                    && action["queue_mapping"].as_u64() == Some(queue as u64),
                "incorrect {protocol} steering: {action}"
            );
            action["stats"]["packets"]
                .as_u64()
                .with_context(|| format!("missing {protocol} steering packet counter"))
        };
        counter(1, 0)?;
        self.flows
            .iter()
            .enumerate()
            .map(|(index, (_, queue))| counter(10 + index, *queue))
            .collect()
    }
}

/// Direct all subsequent peer traffic to TX queue 0 or 1, verified by readback.
///
/// Requires [`sender`]. Recreates its filter between sending phases, with no
/// concurrent peer sender. Isolation tests can leave earlier RX queued and paused;
/// this is deterministic veth steering, not per-flow hashing or hardware RSS.
pub fn steer(queue: usize) -> Result<()> {
    ensure!(queue < 2, "test steering queue must be 0 or 1");
    command(
        "tc",
        &[
            "filter", "delete", "dev", "xdp-tx", "parent", "1:", "pref", "1",
        ],
    )?;
    add_steering(queue)?;
    println!(
        "Steering queue {queue}: {} packets",
        steering_packets(queue)?
    );
    Ok(())
}

/// Install the fixture-owned match-all filter; every peer packet uses this queue.
fn add_steering(queue: usize) -> Result<()> {
    command(
        "tc",
        &[
            "filter",
            "add",
            "dev",
            "xdp-tx",
            "parent",
            "1:",
            "protocol",
            "all",
            "pref",
            "1",
            "handle",
            "1",
            "matchall",
            "action",
            "skbedit",
            "queue_mapping",
            &queue.to_string(),
        ],
    )?;
    Ok(())
}

/// Validate the installed queue mapping and return its processed-packet count.
/// Probes compare snapshots to require an exact delta, not just an installed rule.
fn steering_packets(queue: usize) -> Result<u64> {
    let filters: Vec<Value> = serde_json::from_str(&command(
        "tc",
        &[
            "-j", "-s", "filter", "show", "dev", "xdp-tx", "parent", "1:",
        ],
    )?)?;
    let action = filters
        .iter()
        .find_map(|filter| filter.get("options")?.get("actions")?.as_array()?.first())
        .with_context(|| format!("missing steering action: {filters:?}"))?;
    ensure!(
        action["kind"] == "skbedit" && action["queue_mapping"].as_u64() == Some(queue as u64),
        "incorrect queue steering: {action}"
    );
    action["stats"]["packets"]
        .as_u64()
        .context("missing steering packet count")
}

/// Read xdp-rx's native attachment ID, or `None` when nothing is attached.
///
/// The ID may identify libxdp's dispatcher. Tests combine stable identity with
/// continued packet delivery to verify socket reuse and teardown behavior.
pub fn program_id() -> Result<Option<u64>> {
    program_on("xdp-rx", None)
}

pub fn tcp_program_id(network: &crate::Network) -> Result<Option<u64>> {
    program_on("server0", Some(&network.server))
}

fn program_on(interface: &str, namespace: Option<&str>) -> Result<Option<u64>> {
    let mut args = vec!["-j", "-d"];
    if let Some(namespace) = namespace {
        args.extend(["-n", namespace]);
    }
    args.extend(["link", "show", "dev", interface]);
    let links: Vec<Value> = serde_json::from_str(&command("ip", &args)?)?;
    let link = links.first().context("missing server link")?;
    let Some(xdp) = link.get("xdp") else {
        return Ok(None);
    };
    ensure!(xdp["mode"] == 1, "expected native XDP: {xdp}");
    Ok(Some(
        xdp["prog"]["id"]
            .as_u64()
            .with_context(|| format!("missing program ID: {xdp}"))?,
    ))
}

fn pattern(tag: u8, phase: u8, direction: u8) -> Pattern {
    Pattern {
        nonce: (u128::from(std::process::id()) << 8) | u128::from(tag),
        phase,
        direction,
    }
}

/// A paced Linux-peer transfer. Keep one receiving transfer active at a time
/// on a shared peer socket; queue-isolation tests may leave another paused.
pub struct PeerTraffic {
    incoming: Pattern,
    replies: Verifier,
    count: usize,
    sent: usize,
    packet: [u8; MAX_PACKET_SIZE],
    buffer: [u8; MAX_PACKET_SIZE],
}

impl PeerTraffic {
    pub fn new(tag: u8, phase: u8, count: usize) -> Result<Self> {
        ensure!(count > 0, "traffic count must be nonzero");
        Ok(Self {
            incoming: pattern(tag, phase, 0),
            replies: Verifier::new(pattern(tag, phase, 1), count),
            count,
            sent: 0,
            packet: [0; MAX_PACKET_SIZE],
            buffer: [0; MAX_PACKET_SIZE],
        })
    }

    /// Send up to the bounded outstanding window; return the cumulative count.
    pub fn send(&mut self, peer: &RawSocket) -> Result<usize> {
        const WINDOW: usize = 8;
        while self.sent < self.count && self.sent - self.replies.received() < WINDOW {
            let length = self.incoming.write(self.sent, &mut self.packet);
            peer.send(&self.packet[..length])?;
            self.sent += 1;
        }
        Ok(self.sent)
    }

    /// Nonblocking reply verification, preserving the socket's receive timeout.
    pub fn receive(&mut self, peer: &RawSocket) -> Result<()> {
        loop {
            match peer.recv_nonblocking(&mut self.buffer) {
                Ok(length) => {
                    if length >= 14 && self.buffer[..6] == [2, 0, 0, 0, 0, 1] {
                        self.replies.record(&self.buffer[..length])?;
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(error) => return Err(error.into()),
            }
        }
    }

    pub fn finished(&self) -> bool {
        self.replies.received() == self.count
    }
}

fn echo_received(
    socket: &mut PacketSocket,
    verifier: &mut Verifier,
    outgoing: Pattern,
) -> Result<()> {
    socket.progress()?;
    let mut packet = [0; MAX_PACKET_SIZE];
    loop {
        let Some(frame) = socket.receive()? else {
            break;
        };
        let previous = verifier.received();
        verifier.record(frame.bytes())?;
        if verifier.received() == previous {
            continue;
        }
        let sequence = usize::try_from(u64::from_be_bytes(frame.bytes()[40..48].try_into()?))?;
        drop(frame);
        let length = outgoing.write(sequence, &mut packet);
        ensure!(
            socket.try_send(&packet[..length])?,
            "queue reply pool exhausted"
        );
    }
    socket.progress()
}

/// Send paced tagged frames and verify their queue, exact bytes, and replies.
///
/// Call [`steer`] first. Both open sockets are polled so delivery to the wrong
/// queue fails. `tag` identifies the stream; `phase` distinguishes fresh probes
/// after steering changes. Traffic has a 10-second deadline; success also requires
/// all replies, TX completions, an exact steering-counter delta, and recovered
/// frame ownership.
pub fn probe(
    peer: &RawSocket,
    sockets: &mut [Option<PacketSocket>; 2],
    queue: usize,
    tag: u8,
    phase: u8,
    count: usize,
) -> Result<()> {
    let socket = sockets
        .get(queue)
        .and_then(Option::as_ref)
        .context("probe queue is not open")?;
    let completed = socket.counters().tx_completed + count as u64;
    let before = steering_packets(queue)?;
    let mut at_server = Verifier::new(pattern(tag, phase, 0), count);
    let mut traffic = PeerTraffic::new(tag, phase, count)?;
    let started = Instant::now();
    loop {
        ensure!(
            started.elapsed() < Duration::from_secs(10),
            "queue {queue} probe timeout: server={}",
            at_server.received()
        );
        traffic.send(peer)?;
        for (index, socket) in sockets.iter_mut().enumerate() {
            let Some(socket) = socket else { continue };
            let previous = at_server.received();
            echo_received(socket, &mut at_server, pattern(tag, phase, 1))?;
            ensure!(
                previous == at_server.received() || index == queue,
                "tag {tag} arrived on queue {index}, expected {queue}"
            );
        }
        traffic.receive(peer)?;
        if at_server.received() == count
            && traffic.finished()
            && sockets[queue]
                .as_ref()
                .context("queue closed during probe")?
                .counters()
                .tx_completed
                == completed
        {
            break;
        }
        thread::yield_now();
    }
    ensure!(
        steering_packets(queue)? - before == count as u64,
        "steering counters did not account for every sent packet"
    );
    for socket in sockets.iter_mut().flatten() {
        socket.progress()?;
        check_recovered(socket)?;
    }
    println!(
        "PASS: queue={queue}, tag={tag}, phase={phase}, exact RX/TX={count}, sizes={:?}",
        at_server.per_size()
    );
    Ok(())
}
