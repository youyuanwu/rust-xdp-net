//! Background AF_XDP workers with an ordinary multithreaded Tokio application.

use std::thread;

use anyhow::{Context, Result};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::compat::FuturesAsyncReadCompatExt;
use xdp_net::{ShutdownHandle, XdpApp, bridge::TcpBridge, tcp::TcpOptions};

fn main() -> Result<()> {
    let name = std::env::args()
        .nth(1)
        .context("usage: tcp_bridge_echo <dedicated-interface> (never the host uplink)")?;
    let bridge = TcpBridge::new([0])?;
    let workers = bridge.clone();
    let app = XdpApp::new(name, "192.0.2.2/24".parse().expect("valid service CIDR"));
    let shutdown = app.shutdown_handle();
    thread::scope(|scope| {
        let stop = shutdown.clone();
        let backend = scope.spawn(move || {
            let result = app.run(move |worker| {
                let bridge = workers.clone();
                async move { bridge.run(worker).await }
            });
            if result.is_err() {
                stop.request();
            }
            result
        });
        let application = run_application(bridge, shutdown.clone());
        shutdown.request();
        let backend = backend
            .join()
            .map_err(|panic| anyhow::anyhow!("XdpApp thread panicked: {panic:?}"))
            .and_then(|result| result);
        match (application, backend) {
            (Err(app), Err(backend)) => {
                Err(app.context(format!("XdpApp also failed: {backend:#}")))
            }
            (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
            (Ok(()), Ok(())) => Ok(()),
        }
    })
}

fn run_application(bridge: TcpBridge, shutdown: ShutdownHandle) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()?;
    let result = runtime.block_on(async {
        let application = async {
            bridge.wait_ready().await?;
            let mut listener = bridge.listen(8000, 1, TcpOptions::default()).await?;
            println!("Listening on 192.0.2.2:8000 (one bridged connection)");
            let stream = listener.accept().await?;
            drop(listener);
            tokio::spawn(async move {
                let mut stream = stream.compat();
                let mut buffer = [0; 4096];
                loop {
                    let length = stream.read(&mut buffer).await?;
                    if length == 0 {
                        break;
                    }
                    stream.write_all(&buffer[..length]).await?;
                }
                stream.shutdown().await?;
                Ok::<(), anyhow::Error>(())
            })
            .await
            .context("Tokio echo task panicked")?
        };
        tokio::select! {
            biased;
            result = application => result,
            () = shutdown.cancelled() => Err(anyhow::anyhow!("XdpApp stopped during echo")),
        }
    });
    drop(runtime);
    result
}
