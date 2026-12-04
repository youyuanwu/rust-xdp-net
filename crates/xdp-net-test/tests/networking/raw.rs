use anyhow::Result;
use xdp_net_test::{packets, topology};

#[test]
fn single_frame() -> Result<()> {
    topology(true, |_| packets::run("xdp-tx", "xdp-rx", false))
}

#[test]
fn duplex_stress() -> Result<()> {
    topology(true, |_| packets::run("xdp-tx", "xdp-rx", true))
}
