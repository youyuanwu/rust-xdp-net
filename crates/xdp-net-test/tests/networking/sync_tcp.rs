use anyhow::Result;
use xdp_net_test::{Backend, Mode};

use super::tcp_cases;

#[test]
fn dynamic_arp_and_icmp() -> Result<()> {
    tcp_cases::dynamic_arp_and_icmp(Backend::Sync)
}

#[test]
fn exact_echo() -> Result<()> {
    tcp_cases::exact_echo(Backend::Sync)
}

#[test]
fn sequential_connections() -> Result<()> {
    tcp_cases::sequential_connections(Backend::Sync)
}

#[test]
fn concurrent_clients() -> Result<()> {
    tcp_cases::concurrent_clients(Backend::Sync)
}

#[test]
fn paused_reader_flow_control() -> Result<()> {
    tcp_cases::paused_reader_flow_control(Backend::Sync)
}

#[test]
fn reset_and_reconnect() -> Result<()> {
    tcp_cases::reset_and_reconnect(Backend::Sync)
}

#[test]
fn active_open() -> Result<()> {
    tcp_cases::active_open(Backend::Sync, false)
}

#[test]
fn client_egress_delay() -> Result<()> {
    tcp_cases::client_egress_delay(Backend::Sync)
}

#[test]
fn ack_loss_retransmission() -> Result<()> {
    tcp_cases::ack_loss_retransmission(Backend::Sync)
}

#[test]
fn connection_timeout() -> Result<()> {
    tcp_cases::blackholed_connect(Backend::Sync, Mode::Timeout)
}
