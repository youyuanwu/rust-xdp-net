use std::{io, net::SocketAddrV4};

use bytes::Bytes;
use hyper::{Request, Response, Uri, body::Incoming};
use xdp_net::{
    runtime::ReactorHandle,
    tcp::{TcpOptions, TcpStream},
};

use crate::{BoxError, Connection, HttpVersion};

/// Backend dialing, URI validation, or HTTP protocol failure.
pub type Error = http_local::ClientError<io::Error>;

/// Native TCP options and the explicitly selected HTTP protocol.
#[derive(Clone, Copy, Debug)]
pub struct ClientConfig {
    pub tcp: TcpOptions,
    pub http_version: HttpVersion,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            tcp: TcpOptions::default(),
            http_version: HttpVersion::Http1,
        }
    }
}

/// A `!Send` HTTP client bound to one reactor.
///
/// Native dialing retains automatic ephemeral-port/RSS selection. No connection
/// pool, DNS, TLS, redirects or retries are provided. TCP timeout configuration
/// is native `TcpOptions`, not an additional HTTP handshake or request deadline.
pub struct XdpHttpClient {
    reactor: ReactorHandle,
    config: ClientConfig,
}

impl XdpHttpClient {
    pub fn new(reactor: ReactorHandle) -> Self {
        Self::with_config(reactor, ClientConfig::default())
    }

    pub fn with_config(reactor: ReactorHandle, config: ClientConfig) -> Self {
        Self { reactor, config }
    }

    /// Dial and handshake a persistent connection; consume/drop response bodies.
    pub async fn connect(&self, remote: SocketAddrV4) -> Result<Connection, Error> {
        if self.config.http_version == HttpVersion::Http1 {
            return http1_connect(&self.reactor, remote, self.config.tcp).await;
        }
        #[cfg(feature = "http2")]
        {
            http2_connect(&self.reactor, remote, self.config.tcp).await
        }
        #[cfg(not(feature = "http2"))]
        {
            Err(unsupported_protocol())
        }
    }

    /// Send one request to an absolute cleartext URI with a literal IPv4 host.
    ///
    /// Port 80 is the default. Hostnames, IPv6, HTTPS, user information and zero
    /// ports are rejected before native socket allocation. HTTP/1 supplies a
    /// missing Host header and sends only path/query on the wire.
    pub async fn request<B>(&self, request: Request<B>) -> Result<Response<Incoming>, Error>
    where
        B: hyper::body::Body<Data = Bytes> + 'static,
        B::Error: Into<BoxError>,
    {
        if self.config.http_version != HttpVersion::Http1 && !cfg!(feature = "http2") {
            return Err(unsupported_protocol());
        }
        let connector = |uri: Uri| {
            let reactor = self.reactor.clone();
            let options = self.config.tcp;
            async move {
                let remote = endpoint(&uri)?;
                TcpStream::connect(&reactor, remote, options).await
            }
        };
        http_local::Client::new(connector)
            .http_version(self.config.http_version)
            .request(request)
            .await
    }
}

fn unsupported_protocol() -> Error {
    Error::Connect(io::Error::new(
        io::ErrorKind::Unsupported,
        "enable xdp-net-http's http2 feature to use HTTP/2",
    ))
}

/// Dial native TCP and handshake HTTP/1.1 on the worker's LocalSet.
pub async fn http1_connect(
    reactor: &ReactorHandle,
    remote: SocketAddrV4,
    options: TcpOptions,
) -> Result<Connection, Error> {
    let stream = TcpStream::connect(reactor, remote, options)
        .await
        .map_err(Error::Connect)?;
    Connection::http1(stream).await.map_err(Error::Http)
}

/// Dial native TCP and handshake prior-knowledge cleartext HTTP/2.
#[cfg(feature = "http2")]
pub async fn http2_connect(
    reactor: &ReactorHandle,
    remote: SocketAddrV4,
    options: TcpOptions,
) -> Result<Connection, Error> {
    let stream = TcpStream::connect(reactor, remote, options)
        .await
        .map_err(Error::Connect)?;
    Connection::http2(stream).await.map_err(Error::Http)
}

fn endpoint(uri: &Uri) -> io::Result<SocketAddrV4> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "HTTP endpoint must use cleartext http, a literal IPv4 host, and a nonzero port",
        )
    };
    if uri.scheme_str() != Some("http") {
        return Err(invalid());
    }
    let authority = uri.authority().ok_or_else(invalid)?.as_str();
    let remote = if authority.contains(':') {
        authority.parse::<SocketAddrV4>().map_err(|_| invalid())?
    } else {
        SocketAddrV4::new(authority.parse().map_err(|_| invalid())?, 80)
    };
    if remote.port() == 0 {
        return Err(invalid());
    }
    Ok(remote)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_shot_endpoints_reject_unsupported_transports_and_invalid_ports() {
        for uri in [
            "https://192.0.2.1:8001/",
            "http://example.test/",
            "http://[::1]:8001/",
            "http://192.0.2.1:0/",
            "http://192.0.2.1:bad/",
            "http://192.0.2.1:65536/",
            "http://user@192.0.2.1/",
            "/relative",
        ] {
            assert_eq!(
                endpoint(&uri.parse().unwrap()).unwrap_err().kind(),
                io::ErrorKind::InvalidInput,
                "{uri}"
            );
        }
        assert_eq!(
            endpoint(&"http://192.0.2.1/echo?q=1".parse().unwrap()).unwrap(),
            "192.0.2.1:80".parse::<SocketAddrV4>().unwrap()
        );
        assert_eq!(
            endpoint(&"http://192.0.2.1:8001/".parse().unwrap()).unwrap(),
            "192.0.2.1:8001".parse::<SocketAddrV4>().unwrap()
        );
    }
}
