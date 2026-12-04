use std::{
    io::{Read, Write},
    net::Shutdown,
    thread,
    time::Duration,
};

use anyhow::{Result, ensure};
use xdp_net_test::{Backend, Event, Mode, Server, peer, topology};

use super::tcp_cases;

#[test]
fn dynamic_arp_and_icmp() -> Result<()> {
    tcp_cases::dynamic_arp_and_icmp(Backend::Async)
}

#[test]
fn exact_echo() -> Result<()> {
    tcp_cases::exact_echo(Backend::Async)
}

#[test]
fn sequential_connections() -> Result<()> {
    tcp_cases::sequential_connections(Backend::Async)
}

#[test]
fn concurrent_clients() -> Result<()> {
    tcp_cases::concurrent_clients(Backend::Async)
}

#[test]
fn paused_reader_flow_control() -> Result<()> {
    tcp_cases::paused_reader_flow_control(Backend::Async)
}

#[test]
fn reset_and_reconnect() -> Result<()> {
    tcp_cases::reset_and_reconnect(Backend::Async)
}

#[test]
fn active_open() -> Result<()> {
    tcp_cases::active_open(Backend::Async, false)
}

#[test]
fn client_egress_delay() -> Result<()> {
    tcp_cases::client_egress_delay(Backend::Async)
}

#[test]
fn ack_loss_retransmission() -> Result<()> {
    tcp_cases::ack_loss_retransmission(Backend::Async)
}

#[test]
fn connection_timeout() -> Result<()> {
    tcp_cases::blackholed_connect(Backend::Async, Mode::Timeout)
}

#[test]
fn write_half_close_preserves_read_side() -> Result<()> {
    tcp_cases::active_open(Backend::Async, true)
}

#[test]
fn cancelled_connects() -> Result<()> {
    tcp_cases::blackholed_connect(Backend::Async, Mode::Cancel)
}

#[test]
fn cancelled_read() -> Result<()> {
    topology(false, |network| {
        let mut server = Server::start(network, Backend::Async, Mode::ReadCancel)?;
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
    topology(false, |network| network.run(Backend::Async, Mode::Shutdown))
}

#[test]
fn ingress_flood_fairness() -> Result<()> {
    tcp_cases::with_echo(Backend::Async, |_network, _server| {
        let mut flood = peer::Flood::start()?;
        for _ in 0..8 {
            peer::transfer(&vec![42; 65536], 4096, false)?;
        }
        thread::sleep(Duration::from_millis(50));
        ensure!(flood.finish()? >= 256, "insufficient flood traffic");
        Ok(())
    })
}
