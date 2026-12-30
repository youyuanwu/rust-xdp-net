use super::BridgeIo;
use hyper::Uri;
use hyper_util::rt::TokioIo;
use std::{
    io,
    net::SocketAddrV4,
    pin::Pin,
    task::{Context, Poll},
};
use tower::Service;
use xdp_net::{bridge::XdpBridge, tcp::TcpOptions};

/// Cleartext connector for `Endpoint::connect_with_connector`. Requires
/// `http://<IPv4>:<port>`; no DNS, kernel TCP fallback or TLS downgrade.
#[derive(Clone)]
pub struct BridgeConnector(XdpBridge);

impl BridgeConnector {
    /// Route cleartext tonic connections through this bridge's network workers.
    pub fn new(bridge: XdpBridge) -> Self {
        Self(bridge)
    }
}

pub(super) async fn dial(bridge: &XdpBridge, uri: &Uri, scheme: &str) -> io::Result<BridgeIo> {
    let remote = uri
        .authority()
        .and_then(|authority| authority.as_str().parse::<SocketAddrV4>().ok())
        .filter(|remote| uri.scheme_str() == Some(scheme) && remote.port() != 0)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("bridge endpoint must use {scheme}://<IPv4>:<nonzero port>"),
            )
        })?;
    bridge
        .connect(remote, TcpOptions::default())
        .await
        .map(BridgeIo::new)
}

impl Service<Uri> for BridgeConnector {
    type Response = TokioIo<BridgeIo>;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = io::Result<Self::Response>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let bridge = self.0.clone();
        Box::pin(async move { dial(&bridge, &uri, "http").await.map(TokioIo::new) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn invalid_endpoints_fail_before_waiting_for_a_worker() {
        let bridge = XdpBridge::new([0]).unwrap();
        let mut connector = BridgeConnector::new(bridge.clone());
        for uri in [
            "/relative",
            "https://192.0.2.1:443",
            "http://service.test:80",
            "http://user@192.0.2.1:80",
            "http://[::1]:80",
            "http://192.0.2.1",
            "http://192.0.2.1:0",
            "http://192.0.2.1:65536",
        ] {
            let result =
                tokio::time::timeout(Duration::from_secs(1), connector.call(uri.parse().unwrap()))
                    .await
                    .unwrap();
            assert!(
                matches!(result, Err(e) if e.kind() == io::ErrorKind::InvalidInput),
                "{uri}"
            );
        }
        #[cfg(feature = "bridge-tls")]
        {
            use tonic_tls::Transport;
            let transport = crate::bridge::BridgeTransport::new(bridge);
            let uri = Uri::from_static("http://192.0.2.1:443");
            let result = tokio::time::timeout(Duration::from_secs(1), transport.connect(&uri))
                .await
                .unwrap();
            assert!(matches!(result, Err(e) if e.kind() == io::ErrorKind::InvalidInput));
        }
    }
}
