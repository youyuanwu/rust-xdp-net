use std::{
    io::{Read, Write},
    net::{Shutdown, TcpListener},
    thread,
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use xdp_net_test::{CLIENT, Event, MIB, Mode, Network, Server, capture, command, peer, topology};

fn with_echo(test: impl FnOnce(&Network, &mut Server) -> Result<()>) -> Result<()> {
    topology(false, |network| {
        let mut server = Server::start(network, Mode::Serve)?;
        test(network, &mut server)?;
        server.finish()?;
        Ok(())
    })
}

fn active_open_case(defer_echo: bool) -> Result<()> {
    topology(false, |network| {
        let listener = TcpListener::bind((CLIENT, 8001))?;
        let linux = thread::spawn(move || peer::serve_linux(listener, defer_echo));
        let result = network.run(Mode::Connect);
        let peer = linux
            .join()
            .map_err(|panic| anyhow::anyhow!("Linux peer panicked: {panic:?}"))?;
        result?;
        peer?;
        network.capture().wait(|stats| stats.tcp_packets > 0)?;
        Ok(())
    })
}

fn blackholed_connect(mode: Mode) -> Result<()> {
    topology(false, |network| {
        let mut impairment = peer::Impairment::new("tcp")?;
        network.run(mode)?;
        ensure!(
            impairment.stats()?.1 > 0,
            "TCP blackhole dropped no replies"
        );
        impairment.finish()
    })
}

#[test]
fn dynamic_arp_and_icmp() -> Result<()> {
    with_echo(|network, _server| {
        ensure!(
            !command("ip", &["neigh", "show", "dev", "client0"])?.contains("192.0.2.2"),
            "prepopulated ARP"
        );
        peer::ping()?;
        ensure!(
            command("ip", &["neigh", "show", "dev", "client0"])?.contains("02:00:00:00:00:02"),
            "ARP resolution failed"
        );
        network
            .capture()
            .wait(|stats| stats.arp_requests > 0 && stats.arp_replies > 0)
    })
}

#[test]
fn exact_echo() -> Result<()> {
    with_echo(|_network, _server| {
        for (size, chunk) in [(128, 13), (1460, 1460), (MIB, 4096)] {
            let data: Vec<_> = (0..size).map(|offset| offset as u8).collect();
            peer::transfer(&data, chunk, false)?;
        }
        Ok(())
    })
}

#[test]
fn sequential_connections() -> Result<()> {
    with_echo(|_network, server| {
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
        Ok(())
    })
}

#[test]
fn concurrent_clients() -> Result<()> {
    with_echo(|_network, _server| {
        thread::scope(|scope| {
            let clients: Vec<_> = (0..8)
                .map(|index| scope.spawn(move || peer::transfer(&vec![index; 65536], 4096, false)))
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
        })
    })
}

#[test]
fn paused_reader_flow_control() -> Result<()> {
    with_echo(|network, _server| {
        let before = network.capture().stats()?.zero_windows;
        peer::transfer(&vec![42; MIB], 4096, true)?;
        network.capture().wait(|stats| stats.zero_windows > before)
    })
}

#[test]
fn reset_and_reconnect() -> Result<()> {
    with_echo(|_network, server| {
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
        Ok(())
    })
}

#[test]
fn active_open() -> Result<()> {
    active_open_case(false)
}

#[test]
fn client_egress_delay() -> Result<()> {
    with_echo(|_network, _server| {
        let mut impairment = peer::Impairment::new("delay")?;
        let started = Instant::now();
        peer::transfer(b"delayed-kernel-egress", 4096, false)?;
        ensure!(
            started.elapsed() >= Duration::from_millis(40) && impairment.stats()?.0 > 0,
            "delay did not affect traffic"
        );
        impairment.finish()
    })
}

#[test]
fn ack_loss_retransmission() -> Result<()> {
    with_echo(|network, _server| {
        let mut stream = peer::connect()?;
        let port = stream.local_addr()?.port();
        thread::sleep(Duration::from_millis(50));
        let capture = network.capture();
        let before = capture.stats()?.repeated.get(&port).copied().unwrap_or(0);
        let mut impairment = peer::Impairment::new("acks")?;
        let packet = b"verify-smoltcp-retransmission".repeat(16);
        stream.write_all(&packet)?;
        let mut reply = vec![0; packet.len()];
        stream.read_exact(&mut reply)?;
        ensure!(reply == packet, "ACK-loss echo corruption");
        capture.wait(|stats| stats.repeated.get(&port).copied().unwrap_or(0) > before)?;
        ensure!(
            impairment.stats()?.1 > 0,
            "ACK impairment dropped no packets"
        );
        impairment.finish()?;
        stream.shutdown(Shutdown::Write)?;
        ensure!(
            stream.read(&mut [0])? == 0,
            "duplicate bytes delivered after retransmission"
        );
        Ok(())
    })
}

#[test]
fn connection_timeout() -> Result<()> {
    blackholed_connect(Mode::Timeout)
}

#[test]
fn write_half_close_preserves_read_side() -> Result<()> {
    active_open_case(true)
}

#[test]
fn cancelled_connects() -> Result<()> {
    blackholed_connect(Mode::Cancel)
}

#[test]
fn cancelled_read() -> Result<()> {
    topology(false, |network| {
        let mut server = Server::start(network, Mode::ReadCancel)?;
        let mut stream = peer::connect()?;
        server.event(Event::ReadCancelled)?;
        stream.write_all(b"after-cancel")?;
        stream.shutdown(Shutdown::Write)?;
        let mut data = Vec::new();
        stream.read_to_end(&mut data)?;
        ensure!(
            data == b"after-cancel",
            "cancelled read consumed or corrupted bytes"
        );
        server.finish()?;
        Ok(())
    })
}

#[test]
fn shutdown_wakes_pending_accept() -> Result<()> {
    topology(false, |network| network.run(Mode::Shutdown))
}

#[test]
fn lost_final_acks_retransmit_and_reclaim_sockets() -> Result<()> {
    with_echo(|network, server| {
        let mut stream = peer::connect()?;
        let port = stream.local_addr()?.port();
        stream.write_all(b"close-retry")?;
        let mut reply = [0; 11];
        stream.read_exact(&mut reply)?;
        ensure!(&reply == b"close-retry", "incorrect echo before close");

        let mut impairment = peer::Impairment::new("acks")?;
        stream.shutdown(Shutdown::Write)?;
        ensure!(stream.read(&mut reply[..1])? == 0, "missing server FIN");
        let started = Instant::now();
        loop {
            let drops = impairment.stats()?.1;
            if drops >= 2 {
                ensure!(drops == 2, "expected two final ACK drops, got {drops}");
                break;
            }
            ensure!(
                started.elapsed() < Duration::from_secs(5),
                "missing final ACK drops"
            );
            thread::sleep(Duration::from_millis(1));
        }
        impairment.finish()?;
        peer::transfer(b"unrelated-flow", 4096, false)?;
        let report = server.finish()?;
        ensure!(
            report.accepted == 2 && report.closed == 2 && report.resets == 0,
            "unexpected close recovery: {report:?}"
        );
        network
            .capture()
            .wait(|stats| stats.tcp_fins.get(&port).is_some_and(|count| *count >= 3))
    })
}

#[test]
fn ingress_flood_fairness() -> Result<()> {
    with_echo(|_network, _server| {
        let mut flood = peer::Flood::start()?;
        for _ in 0..8 {
            peer::transfer(&vec![42; 65536], 4096, false)?;
        }
        thread::sleep(Duration::from_millis(50));
        ensure!(flood.finish()? >= 256, "insufficient flood traffic");
        Ok(())
    })
}
