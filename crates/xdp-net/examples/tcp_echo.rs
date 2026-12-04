//! Echo one connection using a dedicated interface, never the host's uplink.

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use futures_util::io::{AsyncReadExt, AsyncWriteExt};
use smoltcp::{
    iface::{Config, Interface},
    time::Instant,
    wire::{EthernetAddress, IpCidr, Ipv4Address},
};
use xdp_net::{
    XdpDevice,
    runtime::Reactor,
    tcp::{TcpListener, TcpOptions},
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let name = std::env::args()
        .nth(1)
        .context("usage: tcp_echo <dedicated-interface>")?;
    let mac = std::fs::read_to_string(format!("/sys/class/net/{name}/address"))?;
    let mac: EthernetAddress = mac
        .trim()
        .parse()
        .map_err(|()| anyhow::anyhow!("invalid MAC address on {name}"))?;
    let mut device = XdpDevice::open(&name)?;
    let mut config = Config::new(mac.into());
    config.random_seed = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64;
    let mut interface = Interface::new(config, &mut device, Instant::from_millis(0));
    interface.update_ip_addrs(|addresses| {
        addresses
            .push(IpCidr::new(Ipv4Address::new(192, 0, 2, 2).into(), 24))
            .expect("one address fits");
    });

    let reactor = Reactor::new(device, interface);
    let handle = reactor.handle();
    let mut listener = TcpListener::bind(&handle, 8000, 1, TcpOptions::default())?;
    println!("Listening on 192.0.2.2:8000 via {name} (one connection)");

    let echo = async {
        let mut stream = listener.accept().await?;
        drop(listener);
        let mut buffer = [0; 4096];
        loop {
            let length = stream.read(&mut buffer).await?;
            if length == 0 {
                break;
            }
            stream.write_all(&buffer[..length]).await?;
        }
        stream.close().await?;
        drop(stream);
        while handle.socket_count() != 0 {
            tokio::task::yield_now().await;
        }
        handle.shutdown();
        Ok::<(), anyhow::Error>(())
    };
    tokio::try_join!(reactor.run(), echo)?;
    Ok(())
}
