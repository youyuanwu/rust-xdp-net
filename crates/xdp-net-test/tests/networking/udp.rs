use std::{
    io,
    net::{SocketAddr, SocketAddrV4, UdpSocket as LinuxSocket},
    sync::mpsc,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use smoltcp::wire::Ipv4Cidr;
use tokio::time::timeout;
use xdp_net::{
    XdpApp, XdpMode,
    tcp::{TcpListener, TcpOptions},
    udp::{MAX_DATAGRAM_SIZE, UdpOptions, UdpSocket},
};
use xdp_net_test::{
    CLIENT, MIB, ROUTED_PEER, SERVER, multi_queue_tcp_topology, routed_tcp_topology, topology,
};

const PORT: u16 = 9000;
const ADDRESS: Ipv4Cidr = Ipv4Cidr::new(SERVER, 24);
const DEADLINE: Duration = Duration::from_secs(3);

fn linux_socket(address: std::net::Ipv4Addr) -> Result<LinuxSocket> {
    let socket = LinuxSocket::bind((address, 0))?;
    socket.set_read_timeout(Some(DEADLINE))?;
    socket.set_write_timeout(Some(DEADLINE))?;
    Ok(socket)
}

fn payloads() -> impl Iterator<Item = Vec<u8>> {
    [0, 1, 17]
        .into_iter()
        .chain(std::iter::repeat_n(
            MAX_DATAGRAM_SIZE,
            MIB.div_ceil(MAX_DATAGRAM_SIZE),
        ))
        .enumerate()
        .map(|(index, size)| {
            (0..size)
                .map(|offset| (offset as u8).wrapping_mul(31) ^ index as u8)
                .collect()
        })
}

#[test]
fn linux_peer_echo_preserves_datagrams_metadata_and_tcp_port_coexistence() -> Result<()> {
    topology(false, |network| {
        let peer = linux_socket(CLIENT)?;
        let expected_peer = peer.local_addr()?;
        let (ready, received) = mpsc::sync_channel(1);
        network.with_app(
            XdpApp::new("server0", ADDRESS),
            move |worker| {
                let ready = ready.clone();
                async move {
                    let mut socket = UdpSocket::bind(&worker.reactor, PORT, UdpOptions::default())?;
                    let _tcp = TcpListener::bind(&worker.reactor, PORT, 1, TcpOptions::default())?;
                    ready.try_send(())?;
                    let mut buffer = [0; MAX_DATAGRAM_SIZE];
                    for expected in payloads() {
                        let (length, meta) = timeout(DEADLINE, socket.recv_from(&mut buffer))
                            .await
                            .context("UDP server receive deadline")??;
                        ensure!(
                            buffer[..length] == expected,
                            "UDP server payload/boundary mismatch"
                        );
                        let smoltcp::wire::IpAddress::Ipv4(source) = meta.endpoint.addr;
                        ensure!(
                            SocketAddr::V4(SocketAddrV4::new(source, meta.endpoint.port))
                                == expected_peer
                                && meta.local_address == Some(SERVER.into()),
                            "incorrect UDP receive metadata: {meta:?}"
                        );
                        timeout(
                            DEADLINE,
                            socket.send_to(
                                &buffer[..length],
                                SocketAddrV4::new(source, meta.endpoint.port),
                            ),
                        )
                        .await
                        .context("UDP echo send deadline")??;
                    }
                    // The peer acknowledges receipt of the final echo before drop discards TX.
                    let (length, _) = timeout(DEADLINE, socket.recv_from(&mut buffer))
                        .await
                        .context("UDP completion deadline")??;
                    ensure!(&buffer[..length] == b"done", "missing UDP completion");
                    Ok(())
                }
            },
            |_| {
                received.recv_timeout(DEADLINE)?;
                let mut buffer = [0; MAX_DATAGRAM_SIZE + 1];
                let mut bytes = 0;
                for data in payloads() {
                    ensure!(
                        peer.send_to(&data, (SERVER, PORT))? == data.len(),
                        "partial Linux UDP send"
                    );
                    let (length, source) = peer.recv_from(&mut buffer)?;
                    ensure!(
                        buffer[..length] == data && source == SocketAddr::from((SERVER, PORT)),
                        "Linux UDP echo payload/boundary/source mismatch"
                    );
                    bytes += length;
                }
                ensure!(
                    bytes >= MIB,
                    "less than 1 MiB of exact UDP payload exchanged"
                );
                peer.send_to(b"done", (SERVER, PORT))?;
                Ok(())
            },
        )?;
        network
            .capture()
            .wait(|stats| stats.udp_packets >= 2 * (3 + MIB.div_ceil(MAX_DATAGRAM_SIZE)) as u64)?;
        network
            .capture()
            .wait(|stats| stats.arp_requests > 0 && stats.arp_replies > 0)
    })
}

#[test]
fn gateway_client_reaches_linux_peer_with_ephemeral_udp_port() -> Result<()> {
    routed_tcp_topology(1, |network| {
        network.run_in_peer(|| {
            let peer = linux_socket(ROUTED_PEER)?;
            let SocketAddr::V4(remote) = peer.local_addr()? else {
                anyhow::bail!("expected IPv4 peer");
            };
            network.with_app(
                XdpApp::new("server0", ADDRESS).gateway(CLIENT),
                move |worker| async move {
                    let mut socket = UdpSocket::bind(&worker.reactor, 0, UdpOptions::default())?;
                    ensure!(
                        socket.local_addr()?.port() >= 49152,
                        "UDP port is not ephemeral"
                    );
                    let mut buffer = [0; MAX_DATAGRAM_SIZE];
                    for data in payloads() {
                        timeout(DEADLINE, socket.send_to(&data, remote))
                            .await
                            .context("routed UDP send deadline")??;
                        let (length, meta) = timeout(DEADLINE, socket.recv_from(&mut buffer))
                            .await
                            .context("routed UDP receive deadline")??;
                        ensure!(
                            buffer[..length] == data
                                && meta.endpoint.addr == ROUTED_PEER.into()
                                && meta.endpoint.port == remote.port()
                                && meta.local_address == Some(SERVER.into()),
                            "routed UDP payload/metadata mismatch"
                        );
                    }
                    Ok(())
                },
                |_| {
                    let mut buffer = [0; MAX_DATAGRAM_SIZE + 1];
                    let mut owner = None;
                    for expected in payloads() {
                        let (length, source) = peer.recv_from(&mut buffer)?;
                        ensure!(
                            buffer[..length] == expected,
                            "routed Linux UDP payload mismatch"
                        );
                        ensure!(source.ip() == SERVER, "UDP used the gateway as its source");
                        if let Some(owner) = owner {
                            ensure!(source == owner, "UDP local endpoint changed");
                        } else {
                            owner = Some(source);
                        }
                        ensure!(
                            peer.send_to(&buffer[..length], source)? == length,
                            "partial routed echo"
                        );
                    }
                    Ok(())
                },
            )
        })?;
        network.capture().wait(|stats| {
            stats.arp_targets.contains(&CLIENT)
                && stats
                    .udp_destinations
                    .contains(&(ROUTED_PEER, [2, 0, 0, 0, 0, 1]))
        })?;
        ensure!(
            !network
                .capture()
                .stats()?
                .arp_targets
                .contains(&ROUTED_PEER),
            "routed UDP incorrectly ARPed the remote peer"
        );
        Ok(())
    })
}

#[test]
fn multiqueue_udp_is_rejected_without_stopping_tcp_workers() -> Result<()> {
    multi_queue_tcp_topology(|network| {
        let (ready, received) = mpsc::sync_channel(2);
        network.with_app(
            XdpApp::new("server0", ADDRESS)
                .queues([0, 1])
                .mode(XdpMode::Native),
            move |worker| {
                let ready = ready.clone();
                async move {
                    let result = UdpSocket::bind(&worker.reactor, PORT, UdpOptions::default());
                    ensure!(
                        matches!(result, Err(error) if error.kind() == io::ErrorKind::Unsupported),
                        "multi-queue UDP did not reject unverified placement"
                    );
                    ensure!(
                        worker.reactor.socket_count() == 0,
                        "guard allocated a socket"
                    );
                    let _tcp = TcpListener::bind(&worker.reactor, PORT, 1, TcpOptions::default())?;
                    ready.try_send(worker.queue_id)?;
                    Ok(())
                }
            },
            |_| {
                let first = received.recv_timeout(DEADLINE)?;
                let second = received.recv_timeout(DEADLINE)?;
                ensure!(first != second, "both workers did not exercise the guard");
                Ok(())
            },
        )
    })
}
