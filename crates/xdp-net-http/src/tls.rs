//! Optional OpenSSL transport adapters. Native socket ownership stays local.
//!
//! Supply configured OpenSSL contexts. Clients enforce peer and name
//! verification, and offer only the selected HTTP protocol in ALPN. HTTP/2
//! requires negotiated `h2`; HTTP/1.1 permits absent ALPN for older peers.
//! Configure server ALPN with [`configure_alpn`] before building its context.
//!
//! Handshakes have no implicit deadline. The incoming adapter bounds concurrent
//! handshakes and logs/isolates peer failures; native accept errors are terminal.
//! Dropping incoming (including HTTP graceful shutdown) cancels pending
//! handshakes. Applications may timeout individual handshakes explicitly.

use std::{
    io,
    num::NonZeroUsize,
    pin::Pin,
    task::{Context, Poll},
};

use futures_core::Stream;
use futures_io::{AsyncRead, AsyncWrite};
use futures_util::{StreamExt, stream::FuturesUnordered};
use hyper::Uri;
use openssl::ssl::{
    AlpnError, Ssl, SslAcceptor, SslAcceptorBuilder, SslConnector, SslVerifyMode, select_next_proto,
};
use tokio::io::{AsyncRead as TokioRead, AsyncWrite as TokioWrite, ReadBuf};
use tokio_openssl::SslStream;
use tokio_util::compat::{Compat, FuturesAsyncReadCompatExt, TokioAsyncReadCompatExt};
use xdp_net::{
    runtime::ReactorHandle,
    tcp::{TcpListener, TcpOptions, TcpStream},
};

use crate::{HttpVersion, Transport};

/// Optional HTTPS transport, explicitly supplied by the application to HTTP.
///
/// This connector owns native dialing and OpenSSL policy; the HTTP client and
/// pool contain no TLS fields or TLS-specific branches.
pub struct TlsTransport {
    reactor: ReactorHandle,
    options: TcpOptions,
    tls: TlsConnector,
}

impl TlsTransport {
    /// Combine native TCP dialing with a configured TLS connector for HTTPS requests.
    pub fn new(reactor: ReactorHandle, options: TcpOptions, tls: TlsConnector) -> Self {
        Self {
            reactor,
            options,
            tls,
        }
    }
}

impl Transport for TlsTransport {
    type Io = TlsStream;
    type Error = io::Error;

    async fn connect(&self, uri: Uri, version: HttpVersion) -> io::Result<TlsStream> {
        let remote = crate::client::endpoint(&uri, "https", 443)?;
        let stream = TcpStream::connect(&self.reactor, remote, self.options).await?;
        self.tls.connect(stream, version).await
    }
}

/// Verified TLS I/O with native acknowledgment flush and write-half shutdown.
///
/// Close sends close_notify once, then flushes ciphertext and closes native TCP's
/// write half. Reads remain available until the peer's close_notify. Drop alone
/// follows native socket cleanup and does not promise a TLS close_notify.
pub struct TlsStream {
    inner: Compat<SslStream<BioStream>>,
    close_notify_sent: bool,
}

impl AsyncRead for TlsStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_read(cx, buffer)
    }
}

impl AsyncWrite for TlsStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buffer)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match Pin::new(&mut self.inner).poll_flush(cx) {
            Poll::Ready(Ok(())) => {
                let native = &mut self.inner.get_mut().get_mut().0;
                Pin::new(native).poll_flush(cx)
            }
            result => result,
        }
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if !self.close_notify_sent {
            match Pin::new(&mut self.inner).poll_close(cx) {
                Poll::Ready(Ok(())) => self.close_notify_sent = true,
                result => return result,
            }
        }
        // Retrying SSL_shutdown while native close waits for ACKs starts its
        // second (read/drain) phase and can reject unread application data.
        let native = &mut self.inner.get_mut().get_mut().0;
        Pin::new(native).poll_shutdown(cx)
    }
}

// OpenSSL BIO_CTRL_FLUSH does not set retry flags on WouldBlock. Native writes
// already submit to the reactor; external TLS flush/close perform native ACK
// waits after the TLS operation, rather than within OpenSSL's BIO callbacks.
struct BioStream(Compat<TcpStream>);

impl TokioRead for BioStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buffer)
    }
}

impl TokioWrite for BioStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buffer)
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// A configured connector with a fixed certificate name and SNI identity.
#[derive(Clone)]
pub struct TlsConnector {
    connector: SslConnector,
    server_name: String,
}

impl TlsConnector {
    /// Validate the fixed certificate name and SNI configuration before dialing.
    pub fn new(connector: SslConnector, server_name: impl Into<String>) -> io::Result<Self> {
        let server_name = server_name.into();
        if server_name.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "TLS server name must not be empty",
            ));
        }
        // Validate OpenSSL's hostname/SNI setup before native socket allocation.
        connector
            .configure()
            .map_err(io::Error::other)?
            .into_ssl(&server_name)
            .map_err(io::Error::other)?;
        Ok(Self {
            connector,
            server_name,
        })
    }

    /// Verify the peer and complete TLS before starting HTTP. Cancellation drops
    /// this native socket; no background handshake task is detached.
    pub async fn connect(&self, stream: TcpStream, version: HttpVersion) -> io::Result<TlsStream> {
        let ssl = self.ssl(version)?;
        let mut stream =
            SslStream::new(ssl, BioStream(stream.compat())).map_err(io::Error::other)?;
        Pin::new(&mut stream)
            .connect()
            .await
            .map_err(io::Error::other)?;
        validate_alpn(
            stream.ssl().selected_alpn_protocol(),
            version != HttpVersion::Http1,
        )?;
        Ok(TlsStream {
            inner: stream.compat(),
            close_notify_sent: false,
        })
    }

    fn ssl(&self, version: HttpVersion) -> io::Result<Ssl> {
        if version != HttpVersion::Http1 && !cfg!(feature = "http2") {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "enable http2 for TLS HTTP/2",
            ));
        }
        let mut config = self.connector.configure().map_err(io::Error::other)?;
        config.set_verify_hostname(true);
        let mut ssl = config
            .into_ssl(&self.server_name)
            .map_err(io::Error::other)?;
        ssl.set_verify(SslVerifyMode::PEER);
        ssl.set_alpn_protos(if version == HttpVersion::Http1 {
            b"\x08http/1.1"
        } else {
            b"\x02h2"
        })
        .map_err(io::Error::other)?;
        Ok(ssl)
    }
}

/// Server certificate/trust context; cloneable across XdpApp workers.
#[derive(Clone)]
pub struct TlsAcceptor {
    acceptor: SslAcceptor,
}

impl TlsAcceptor {
    /// Wrap the caller's server certificate and TLS policy for incoming connections.
    pub fn new(acceptor: SslAcceptor) -> Self {
        Self { acceptor }
    }

    /// Complete one TLS handshake. Callers can apply their own timeout.
    pub async fn accept(&self, stream: TcpStream) -> io::Result<TlsStream> {
        let ssl = Ssl::new(self.acceptor.context()).map_err(io::Error::other)?;
        let mut stream =
            SslStream::new(ssl, BioStream(stream.compat())).map_err(io::Error::other)?;
        Pin::new(&mut stream)
            .accept()
            .await
            .map_err(io::Error::other)?;
        let selected = stream.ssl().selected_alpn_protocol();
        if selected == Some(b"h2") {
            if !cfg!(feature = "http2") {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "enable http2 for negotiated h2",
                ));
            }
        } else {
            validate_alpn(selected, false)?;
        }
        Ok(TlsStream {
            inner: stream.compat(),
            close_notify_sent: false,
        })
    }
}

/// Set HTTP ALPN selection on the application's acceptor builder.
///
/// Prefer `h2` when this crate's http2 feature is enabled, otherwise select
/// `http/1.1`. No overlap is a fatal TLS negotiation error, not a fallback.
pub fn configure_alpn(builder: &mut SslAcceptorBuilder) {
    builder.set_alpn_select_callback(|_, offered| {
        let supported: &[u8] = if cfg!(feature = "http2") {
            b"\x02h2\x08http/1.1"
        } else {
            b"\x08http/1.1"
        };
        select_next_proto(supported, offered).ok_or(AlpnError::ALERT_FATAL)
    });
}

fn validate_alpn(selected: Option<&[u8]>, http2: bool) -> io::Result<()> {
    if (http2 && selected == Some(b"h2"))
        || (!http2 && (selected.is_none() || selected == Some(b"http/1.1")))
    {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "TLS ALPN does not match the requested HTTP protocol",
    ))
}

/// Bounded concurrent handshakes, yielding only verified HTTP TLS connections.
///
/// Failed handshakes are logged and dropped. A stalled peer occupies a bounded
/// slot until cancellation; it does not block peers while other slots remain.
pub fn incoming(
    listener: TcpListener,
    acceptor: TlsAcceptor,
    max_handshakes: NonZeroUsize,
) -> impl Stream<Item = io::Result<TlsStream>> {
    let handshakes = FuturesUnordered::new();
    futures_util::stream::try_unfold(
        (listener, acceptor, handshakes),
        move |(mut listener, acceptor, mut handshakes)| async move {
            loop {
                tokio::select! {
                    accepted = listener.accept(), if handshakes.len() < max_handshakes.get() => {
                        let stream = accepted?;
                        let acceptor = acceptor.clone();
                        handshakes.push(async move { acceptor.accept(stream).await });
                    }
                    result = handshakes.next(), if !handshakes.is_empty() => {
                        match result.expect("nonempty handshake set") {
                            Ok(stream) => return Ok(Some((stream, (listener, acceptor, handshakes)))),
                            Err(error) => tracing::warn!(%error, "TLS peer handshake failed"),
                        }
                    }
                }
            }
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alpn_never_falls_back_from_requested_h2() {
        assert!(validate_alpn(Some(b"h2"), true).is_ok());
        for selected in [
            None,
            Some(b"http/1.1".as_slice()),
            Some(b"other".as_slice()),
        ] {
            assert_eq!(
                validate_alpn(selected, true).unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
        }
        assert!(validate_alpn(None, false).is_ok());
        assert!(validate_alpn(Some(b"http/1.1"), false).is_ok());
        assert!(validate_alpn(Some(b"h2"), false).is_err());
    }
}
