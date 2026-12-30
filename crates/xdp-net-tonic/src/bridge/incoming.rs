use super::BridgeIo;
use futures_core::Stream;
use futures_util::{
    StreamExt,
    stream::{self, BoxStream},
};
use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};
use xdp_net::bridge::BridgeTcpListener;

/// Incoming connections for tonic's `serve_with_incoming[_shutdown]`.
/// Failed handoffs yield `ConnectionAborted` and allow another accept.
/// Terminal errors are logged and yielded once, followed by end of stream.
pub struct BridgeIncoming(BoxStream<'static, io::Result<BridgeIo>>);

impl BridgeIncoming {
    /// Adapt a bridge TCP listener to tonic's incoming connection stream.
    pub fn new(listener: BridgeTcpListener) -> Self {
        let incoming = stream::unfold(Some(listener), |listener| async move {
            let mut listener = listener?;
            match listener.accept().await {
                Ok(stream) => Some((Ok(BridgeIo::new(stream)), Some(listener))),
                Err(error) if listener.is_terminated() => {
                    // Tonic retries incoming errors, even permanent ones.
                    tracing::error!(%error, "XDP bridge listener stopped");
                    Some((Err(error), None))
                }
                Err(error) => Some((
                    Err(io::Error::new(io::ErrorKind::ConnectionAborted, error)),
                    Some(listener),
                )),
            }
        });
        Self(incoming.fuse().boxed())
    }
}

impl Stream for BridgeIncoming {
    type Item = io::Result<BridgeIo>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.as_mut().poll_next(cx)
    }
}
