use anyhow::{Result, ensure};
use xdp_net_test::{Backend, Mode, Network, Server, peer};

#[test]
fn panic_cleanup() -> Result<()> {
    let original = std::fs::read_link("/proc/thread-self/ns/net")?;
    let mut names = Vec::new();
    let mut exercised = false;
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let network = Network::new(false).expect("create isolated cleanup probe");
        names = network.namespace_names().to_vec();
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
