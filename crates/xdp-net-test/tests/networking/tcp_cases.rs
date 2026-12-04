use std::{
    io::{Read, Write},
    net::{Shutdown, TcpListener},
    thread,
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use xdp_net_test::{Backend, CLIENT, MIB, Mode, Network, Server, capture, command, peer, topology};

pub(super) fn with_echo(
    backend: Backend,
    test: impl FnOnce(&Network, &mut Server) -> Result<()>,
) -> Result<()> {
    topology(false, |network| {
        let mut server = Server::start(network, backend, Mode::Serve)?;
        test(network, &mut server)?;
        server.finish()?;
        Ok(())
    })
}

pub(super) fn active_open(backend: Backend, defer_echo: bool) -> Result<()> {
    topology(false, |network| {
        let listener = TcpListener::bind((CLIENT, 8001))?;
        let linux = thread::spawn(move || peer::serve_linux(listener, defer_echo));
        let result = network.run(backend, Mode::Connect);
        let peer = linux
            .join()
            .map_err(|panic| anyhow::anyhow!("Linux peer panicked: {panic:?}"))?;
        result?;
        peer?;
        network.capture().wait(|stats| stats.tcp_packets > 0)?;
        Ok(())
    })
}

pub(super) fn blackholed_connect(backend: Backend, mode: Mode) -> Result<()> {
    topology(false, |network| {
        let mut impairment = peer::Impairment::new("tcp")?;
        network.run(backend, mode)?;
        ensure!(
            impairment.stats()?.1 > 0,
            "TCP blackhole dropped no replies"
        );
        impairment.finish()
    })
}

pub(super) fn dynamic_arp_and_icmp(backend: Backend) -> Result<()> {
    with_echo(backend, |network, _server| {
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

pub(super) fn exact_echo(backend: Backend) -> Result<()> {
    with_echo(backend, |_network, _server| {
        for (size, chunk) in [(128, 13), (1460, 1460), (MIB, 4096)] {
            let data: Vec<_> = (0..size).map(|offset| offset as u8).collect();
            peer::transfer(&data, chunk, false)?;
        }
        Ok(())
    })
}

pub(super) fn sequential_connections(backend: Backend) -> Result<()> {
    with_echo(backend, |_network, server| {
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

pub(super) fn concurrent_clients(backend: Backend) -> Result<()> {
    with_echo(backend, |_network, _server| {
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

pub(super) fn paused_reader_flow_control(backend: Backend) -> Result<()> {
    with_echo(backend, |network, _server| {
        let before = network.capture().stats()?.zero_windows;
        peer::transfer(&vec![42; MIB], 4096, true)?;
        network.capture().wait(|stats| stats.zero_windows > before)
    })
}

pub(super) fn reset_and_reconnect(backend: Backend) -> Result<()> {
    with_echo(backend, |_network, server| {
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

pub(super) fn client_egress_delay(backend: Backend) -> Result<()> {
    with_echo(backend, |_network, _server| {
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

pub(super) fn ack_loss_retransmission(backend: Backend) -> Result<()> {
    with_echo(backend, |network, _server| {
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
