use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_util::compat::{Compat, FuturesAsyncReadCompatExt};
use tonic::transport::server::{Connected, TcpConnectInfo};
use xdp_net::bridge::BridgeTcpStream;

/// Tokio I/O with the original XDP local and peer addresses for tonic requests.
/// Writes go directly to the bounded relay. As with Tokio TCP, flush does not
/// wait for peer ACKs; shutdown still drains the relay and closes the write half.
pub struct BridgeIo(Compat<BridgeTcpStream>);

impl BridgeIo {
    /// Adapt the relay to Tokio I/O while retaining the original socket addresses.
    pub fn new(stream: BridgeTcpStream) -> Self {
        Self(stream.compat())
    }
}

impl Connected for BridgeIo {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        let stream = self.0.get_ref();
        TcpConnectInfo {
            local_addr: Some(stream.local_addr().into()),
            remote_addr: Some(stream.peer_addr().into()),
        }
    }
}

impl AsyncRead for BridgeIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for BridgeIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        // The relay forwards eagerly. OpenSSL's BIO_CTRL_FLUSH cannot retry
        // WouldBlock from the bridge's stronger acknowledgment-based flush.
        Poll::Ready(self.0.get_ref().check())
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}
