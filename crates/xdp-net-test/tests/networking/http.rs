use std::{io::BufReader, thread};

use anyhow::{Result, ensure};
use xdp_net_test::{Backend, MIB, Mode, Server, capture, http::exchange, peer, topology};

#[test]
fn keep_alive_large_body_and_backpressure() -> Result<()> {
    topology(false, |network| {
        let mut server = Server::start(network, Backend::Async, Mode::Http)?;
        let stream = peer::connect()?;
        capture::option(&stream, libc::SOL_SOCKET, libc::SO_RCVBUF, &4096i32)?;
        let mut stream = BufReader::new(stream);
        exchange(&mut stream, b"HTTP over AF_XDP", false, false)?;
        exchange(&mut stream, b"", false, false)?;
        let body: Vec<_> = (0..MIB).map(|offset| offset as u8).collect();
        exchange(&mut stream, &body, true, true)?;
        let report = server.finish()?;
        ensure!(
            report.accepted == 1 && report.closed == 1 && report.resets == 0,
            "HTTP keep-alive connection accounting mismatch: {report:?}"
        );
        network.capture().wait(|stats| stats.zero_windows > 0)?;
        Ok(())
    })
}

#[test]
fn concurrent_requests() -> Result<()> {
    topology(false, |network| {
        let mut server = Server::start(network, Backend::Async, Mode::Http)?;
        thread::scope(|scope| -> Result<()> {
            let clients: Vec<_> = (0..8)
                .map(|index| {
                    scope.spawn(move || {
                        let mut stream = BufReader::new(peer::connect()?);
                        exchange(&mut stream, &vec![index; 65536], true, false)
                    })
                })
                .collect();
            let mut errors = Vec::new();
            for client in clients {
                let result = client
                    .join()
                    .map_err(|panic| anyhow::anyhow!("HTTP client panicked: {panic:?}"))?;
                if let Err(error) = result {
                    errors.push(error);
                }
            }
            ensure!(
                errors.is_empty(),
                "concurrent HTTP clients failed: {errors:?}"
            );
            Ok(())
        })?;
        let report = server.finish()?;
        ensure!(
            report.accepted == 8 && report.closed == 8 && report.resets == 0,
            "HTTP concurrent connection accounting mismatch: {report:?}"
        );
        network.capture().wait(|stats| stats.tcp_packets > 0)?;
        Ok(())
    })
}
