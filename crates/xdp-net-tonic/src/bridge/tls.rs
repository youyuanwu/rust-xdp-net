//! `tonic-tls` adapters. The caller supplies the TLS policy and certificate name.

use super::{BridgeIncoming, BridgeIo, connector::dial};
use hyper::Uri;
use std::io;
use xdp_net::bridge::XdpBridge;

impl tonic_tls::Incoming for BridgeIncoming {
    type Io = BridgeIo;
    type Error = io::Error;
}

/// Underlying TCP dialer for `tonic_tls::openssl::TlsConnector`. Requires
/// `https://<IPv4>:<port>`. The enclosing connector performs the TLS handshake.
#[derive(Clone)]
pub struct BridgeTransport(XdpBridge);

impl BridgeTransport {
    /// Use the bridge for TCP dialing and leave the TLS handshake to the enclosing connector.
    pub fn new(bridge: XdpBridge) -> Self {
        Self(bridge)
    }
}

impl tonic_tls::Transport for BridgeTransport {
    type Io = BridgeIo;
    type Error = io::Error;

    async fn connect(&self, uri: &Uri) -> io::Result<BridgeIo> {
        dial(&self.0, uri, "https").await
    }
}
