use anyhow::{Context, Result, bail};
use smoltcp::wire::Ipv4Cidr;
use xdp_net::{XdpApp, bridge::XdpBridge};

#[derive(clap::Args)]
pub struct Network {
    /// Dedicated interface; never use the host's uplink
    interface: String,
    /// Userspace IPv4 address and prefix; do not assign it to Linux
    #[arg(long, default_value = "192.0.2.2/24")]
    address: String,
    #[arg(long)]
    gateway: Option<std::net::Ipv4Addr>,
}

impl Network {
    pub async fn run<F>(self, application: impl FnOnce(XdpBridge) -> F) -> Result<()>
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        let address = self
            .address
            .parse::<Ipv4Cidr>()
            .map_err(|()| anyhow::anyhow!("expected an IPv4 CIDR such as 192.0.2.2/24"))?;
        let mut app = XdpApp::new(self.interface, address);
        if let Some(gateway) = self.gateway {
            app = app.gateway(gateway);
        }
        let shutdown = app.shutdown_handle();
        let bridge = XdpBridge::new([0])?;
        let workers = bridge.clone();
        let mut backend = tokio::task::spawn_blocking(move || {
            app.run(move |worker| {
                let bridge = workers.clone();
                async move { bridge.run(worker).await }
            })
        });
        let mut task = tokio::spawn(application(bridge));
        let result = tokio::select! {
            backend = &mut backend => {
                task.abort();
                backend.context("XdpApp thread panicked")??;
                bail!("XdpApp exited before gRPC completed");
            }
            result = &mut task => result.context("gRPC task failed").and_then(|result| result),
        };
        shutdown.request();
        let backend = backend.await.context("XdpApp thread panicked")?;
        match (result, backend) {
            (Err(error), Err(backend)) => {
                Err(error.context(format!("XdpApp also failed: {backend:#}")))
            }
            (result, Ok(())) | (Ok(()), result) => result,
        }
    }
}
