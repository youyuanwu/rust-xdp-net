use std::{fmt, future::Future, io, net::SocketAddrV4};

use bytes::Bytes;
use futures_io::{AsyncRead, AsyncWrite};
use hyper::{
    Request, Response, Uri,
    body::Incoming,
    header::{HOST, HeaderValue, InvalidHeaderValue},
};
use xdp_net::{
    runtime::ReactorHandle,
    tcp::{TcpOptions, TcpStream},
};

use crate::{BoxError, Connection, HttpVersion};

/// Transport setup, URI validation, or HTTP protocol failure.
#[derive(Debug)]
pub enum Error<E = io::Error> {
    /// The selected transport could not establish a connection.
    Connect(E),
    /// The HTTP handshake or request failed after transport setup.
    Http(http_local::Error),
    /// The request URI lacks a scheme or destination authority.
    MissingAuthority,
    /// The URI includes user information, which is not supported.
    UnsupportedUserInfo,
    /// The URI authority cannot be encoded as an HTTP Host header.
    InvalidHost(InvalidHeaderValue),
    /// The selected HTTP version requires a feature not enabled in this build.
    UnsupportedProtocol,
}

impl<E: fmt::Display> fmt::Display for Error<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connect(error) => write!(f, "transport connect error: {error}"),
            Self::Http(error) => error.fmt(f),
            Self::MissingAuthority => write!(f, "request URI must have a scheme and authority"),
            Self::UnsupportedUserInfo => write!(f, "request URI user information is not supported"),
            Self::InvalidHost(error) => write!(f, "invalid Host header: {error}"),
            Self::UnsupportedProtocol => {
                write!(f, "enable xdp-net-http's http2 feature to use HTTP/2")
            }
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for Error<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Connect(error) => Some(error),
            Self::Http(error) => Some(error),
            Self::InvalidHost(error) => Some(error),
            _ => None,
        }
    }
}

/// Native TCP options and the explicitly selected HTTP protocol.
#[derive(Clone, Copy, Debug)]
pub struct ClientConfig {
    /// Socket buffers and timeouts for native TCP connections.
    pub tcp: TcpOptions,
    /// HTTP protocol to use after the transport connects.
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

/// Caller-supplied connected I/O, independent of HTTP and pooling.
///
/// The URI retains its scheme, authority and path/query. The transport owns
/// dialing, DNS/proxy policy and any TLS handshake, trust/SNI and ALPN policy.
/// It must return I/O suitable for the selected protocol, or an error. No `Send`
/// bounds are imposed. Closures `Fn(Uri, HttpVersion) -> Future<Result<Io, E>>`
/// implement this trait automatically.
///
/// A pool's connector policy must remain stable while cached connections exist;
/// create a separate pool or clear it before changing trust/identity/routing.
pub trait Transport {
    /// Connected, worker-local byte stream ready for HTTP.
    type Io: AsyncRead + AsyncWrite + Unpin + 'static;
    /// Transport-specific error returned before the HTTP handshake.
    type Error;

    /// Dial `uri` and complete any transport negotiation required by `version`.
    fn connect(
        &self,
        uri: Uri,
        version: HttpVersion,
    ) -> impl Future<Output = Result<Self::Io, Self::Error>>;
}

impl<C, F, T, E> Transport for C
where
    C: Fn(Uri, HttpVersion) -> F,
    F: Future<Output = Result<T, E>>,
    T: AsyncRead + AsyncWrite + Unpin + 'static,
{
    type Io = T;
    type Error = E;

    fn connect(&self, uri: Uri, version: HttpVersion) -> impl Future<Output = Result<T, E>> {
        self(uri, version)
    }
}

/// Default native IPv4 TCP transport. Accepts only cleartext HTTP URIs.
#[derive(Clone)]
pub struct TcpConnector {
    reactor: ReactorHandle,
    options: TcpOptions,
}

impl TcpConnector {
    /// Configure cleartext connections on the given reactor with the supplied socket options.
    pub fn new(reactor: ReactorHandle, options: TcpOptions) -> Self {
        Self { reactor, options }
    }
}

impl Transport for TcpConnector {
    type Io = TcpStream;
    type Error = io::Error;

    async fn connect(&self, uri: Uri, _version: HttpVersion) -> io::Result<TcpStream> {
        let remote = endpoint(&uri, "http", 80)?;
        TcpStream::connect(&self.reactor, remote, self.options).await
    }
}

/// Worker-local HTTP client over caller-supplied connected futures-I/O.
///
/// HTTP does not own TLS or DNS policy. Native convenience constructors retain
/// automatic ephemeral-port/RSS selection. No pooling, redirects or retries are
/// performed; use `ConnectionPool` for pooling. Run on a Tokio LocalSet.
pub struct XdpHttpClient<C = TcpConnector> {
    transport: C,
    version: HttpVersion,
}

impl XdpHttpClient {
    /// Create an HTTP/1.1 client with default native TCP settings.
    pub fn new(reactor: ReactorHandle) -> Self {
        Self::with_config(reactor, ClientConfig::default())
    }

    /// Create a native client with explicit TCP settings and HTTP version.
    pub fn with_config(reactor: ReactorHandle, config: ClientConfig) -> Self {
        Self::with_transport(TcpConnector::new(reactor, config.tcp), config.http_version)
    }

    /// Native convenience dial; custom transports use `connect_uri`.
    pub async fn connect(&self, remote: SocketAddrV4) -> Result<Connection, Error> {
        self.connect_uri(native_uri(remote)).await
    }
}

impl<C> XdpHttpClient<C> {
    /// Use a caller-supplied transport for each connection with the specified HTTP version.
    pub fn with_transport(transport: C, version: HttpVersion) -> Self {
        Self { transport, version }
    }

    /// Return the HTTP version requested for new connections.
    pub fn http_version(&self) -> HttpVersion {
        self.version
    }
}

impl<C: Transport> XdpHttpClient<C> {
    /// Dial the supplied URI through the connector, then handshake HTTP.
    ///
    /// Consume/drop response bodies before awaiting native socket cleanup.
    pub async fn connect_uri(&self, uri: Uri) -> Result<Connection, Error<C::Error>> {
        self.check_protocol()?;
        validate_uri(&uri)?;
        let stream = self
            .transport
            .connect(uri, self.version)
            .await
            .map_err(Error::Connect)?;
        if self.version == HttpVersion::Http1 {
            return Connection::http1(stream).await.map_err(Error::Http);
        }
        #[cfg(feature = "http2")]
        {
            Connection::http2(stream).await.map_err(Error::Http)
        }
        #[cfg(not(feature = "http2"))]
        {
            Err(unsupported_protocol())
        }
    }

    /// Send one absolute-URI request through the caller's connector.
    ///
    /// HTTP/1 supplies a missing Host header and sends path/query on the wire.
    /// HTTPS/DNS support depends entirely on the transport. The native default
    /// rejects HTTPS, hostnames, IPv6 and invalid/zero ports before allocation.
    pub async fn request<B>(
        &self,
        mut request: Request<B>,
    ) -> Result<Response<Incoming>, Error<C::Error>>
    where
        B: hyper::body::Body<Data = Bytes> + 'static,
        B::Error: Into<BoxError>,
    {
        self.check_protocol()?;
        let uri = self.prepare_request(&mut request)?;
        let mut connection = self.connect_uri(uri).await?;
        connection.send_request(request).await.map_err(Error::Http)
    }

    pub(crate) fn check_protocol(&self) -> Result<(), Error<C::Error>> {
        if self.version != HttpVersion::Http1 && !cfg!(feature = "http2") {
            return Err(unsupported_protocol());
        }
        Ok(())
    }

    pub(crate) fn prepare_request<B>(
        &self,
        request: &mut Request<B>,
    ) -> Result<Uri, Error<C::Error>> {
        let uri = request.uri().clone();
        validate_uri(&uri)?;
        let authority = uri.authority().expect("validated URI authority");
        if self.version == HttpVersion::Http1 {
            if !request.headers().contains_key(HOST) {
                let host = HeaderValue::from_str(authority.as_str()).map_err(Error::InvalidHost)?;
                request.headers_mut().insert(HOST, host);
            }
            *request.uri_mut() = uri
                .path_and_query()
                .cloned()
                .map(Uri::from)
                .unwrap_or_else(|| Uri::from_static("/"));
        }
        Ok(uri)
    }
}

fn validate_uri<E>(uri: &Uri) -> Result<(), Error<E>> {
    let authority = uri.authority().ok_or(Error::MissingAuthority)?;
    if uri.scheme().is_none() {
        return Err(Error::MissingAuthority);
    }
    if authority.as_str().contains('@') {
        return Err(Error::UnsupportedUserInfo);
    }
    Ok(())
}

fn unsupported_protocol<E>() -> Error<E> {
    Error::UnsupportedProtocol
}

pub(crate) fn native_uri(remote: SocketAddrV4) -> Uri {
    format!("http://{remote}/")
        .parse()
        .expect("IPv4 socket address forms a valid HTTP URI")
}

/// Dial native TCP and handshake HTTP/1.1 on the worker's LocalSet.
pub async fn http1_connect(
    reactor: &ReactorHandle,
    remote: SocketAddrV4,
    options: TcpOptions,
) -> Result<Connection, Error> {
    XdpHttpClient::with_config(
        reactor.clone(),
        ClientConfig {
            tcp: options,
            http_version: HttpVersion::Http1,
        },
    )
    .connect(remote)
    .await
}

/// Dial native TCP and handshake prior-knowledge cleartext HTTP/2.
#[cfg(feature = "http2")]
pub async fn http2_connect(
    reactor: &ReactorHandle,
    remote: SocketAddrV4,
    options: TcpOptions,
) -> Result<Connection, Error> {
    XdpHttpClient::with_config(
        reactor.clone(),
        ClientConfig {
            tcp: options,
            http_version: HttpVersion::Http2,
        },
    )
    .connect(remote)
    .await
}

pub(crate) fn endpoint(uri: &Uri, scheme: &str, default_port: u16) -> io::Result<SocketAddrV4> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("HTTP endpoint must use {scheme}, a literal IPv4 host, and a nonzero port"),
        )
    };
    if uri.scheme_str() != Some(scheme) {
        return Err(invalid());
    }
    let authority = uri.authority().ok_or_else(invalid)?.as_str();
    let remote = if authority.contains(':') {
        authority.parse::<SocketAddrV4>().map_err(|_| invalid())?
    } else {
        SocketAddrV4::new(authority.parse().map_err(|_| invalid())?, default_port)
    };
    if remote.port() == 0 {
        return Err(invalid());
    }
    Ok(remote)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::Cell, rc::Rc};
    use tokio_util::compat::Compat;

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
                endpoint(&uri.parse().unwrap(), "http", 80)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidInput,
                "{uri}"
            );
        }
        assert_eq!(
            endpoint(&"http://192.0.2.1/echo?q=1".parse().unwrap(), "http", 80).unwrap(),
            "192.0.2.1:80".parse::<SocketAddrV4>().unwrap()
        );
        assert_eq!(
            endpoint(&"http://192.0.2.1:8001/".parse().unwrap(), "http", 80).unwrap(),
            "192.0.2.1:8001".parse::<SocketAddrV4>().unwrap()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn custom_transport_receives_the_full_uri_and_preserves_its_error() {
        let calls = Rc::new(Cell::new(0));
        let observed = calls.clone();
        let transport = move |uri: Uri, version| {
            let calls = observed.clone();
            async move {
                calls.set(calls.get() + 1);
                assert_eq!(version, HttpVersion::Http1);
                tokio::task::yield_now().await;
                Err::<Compat<tokio::io::DuplexStream>, _>(Rc::new(uri))
            }
        };
        let client = XdpHttpClient::with_transport(transport, HttpVersion::Http1);
        let relative = Request::get("/relative")
            .body(http_body_util::Empty::<Bytes>::new())
            .unwrap();
        assert!(matches!(
            client.request(relative).await,
            Err(Error::MissingAuthority)
        ));
        assert_eq!(calls.get(), 0);
        let uri: Uri = "https://service.test/path?q=1".parse().unwrap();
        let request = Request::get(uri.clone())
            .body(http_body_util::Empty::<Bytes>::new())
            .unwrap();
        match client.request(request).await {
            Err(Error::Connect(error)) => assert_eq!(*error, uri),
            _ => panic!("custom transport error was not preserved"),
        }
        assert_eq!(calls.get(), 1);
    }
}
