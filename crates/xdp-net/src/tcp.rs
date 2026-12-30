//! Thread-local async TCP backed by smoltcp. The owning reactor must be running.

use std::{
    future::poll_fn,
    io,
    net::SocketAddrV4,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use futures_io::{AsyncRead, AsyncWrite};
use smoltcp::{
    iface::SocketHandle,
    socket::tcp::{self, RecvError, State},
    time::Duration as StackDuration,
    wire::IpAddress,
};

use crate::runtime::ReactorHandle;

/// Shared TCP port ownership, independent of UDP reservations.
pub type PortRegistry = crate::ports::PortRegistry<crate::protocol::Tcp>;
/// IPv4 TCP full-tuple RSS policy; cannot be used as a UDP policy.
pub type RssConfig = crate::rss::RssConfig<crate::protocol::Tcp>;

/// Per-socket bounded buffers and smoltcp's ingress/connection timeout.
#[derive(Clone, Copy, Debug)]
pub struct TcpOptions {
    /// Capacity in bytes of each TCP receive and transmit buffer.
    pub buffer_size: usize,
    /// TCP inactivity timeout and graceful-close budget after drop.
    /// `None` disables the TCP timeout but retains a ten-second drop budget.
    pub timeout: Option<Duration>,
}

impl Default for TcpOptions {
    fn default() -> Self {
        Self {
            buffer_size: 4096,
            timeout: Some(Duration::from_secs(10)),
        }
    }
}

impl TcpOptions {
    fn socket(self) -> io::Result<tcp::Socket<'static>> {
        if !(1..=1024 * 1024).contains(&self.buffer_size) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "TCP buffer size must be 1..=1048576",
            ));
        }
        let timeout = self
            .timeout
            .map(|timeout| {
                if timeout < Duration::from_millis(1) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "TCP timeout must be at least 1ms",
                    ));
                }
                let micros = u64::try_from(timeout.as_nanos().div_ceil(1000)).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, "TCP timeout is too large")
                })?;
                if micros > i64::MAX as u64 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "TCP timeout must be at least 1ms and fit the stack's clock",
                    ));
                }
                Ok(StackDuration::from_micros(micros))
            })
            .transpose()?;
        let mut socket = tcp::Socket::new(
            tcp::SocketBuffer::new(vec![0; self.buffer_size]),
            tcp::SocketBuffer::new(vec![0; self.buffer_size]),
        );
        socket.set_timeout(timeout);
        socket.set_ack_delay(None);
        socket.set_nagle_enabled(false);
        Ok(socket)
    }
}

/// A bounded listener backlog. A cancelled `accept` does not remove a connection.
pub struct TcpListener {
    reactor: ReactorHandle,
    handles: Vec<SocketHandle>,
    port: u16,
    options: TcpOptions,
}

impl TcpListener {
    /// Listen on this reactor's IPv4 address. Backlog and active sockets share a
    /// reactor-wide 128-socket limit; exceeding it returns `OutOfMemory` without
    /// consuming a pending accepted connection.
    pub fn bind(
        reactor: &ReactorHandle,
        port: u16,
        backlog: usize,
        options: TcpOptions,
    ) -> io::Result<Self> {
        if port == 0 || backlog == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "port and backlog must be nonzero",
            ));
        }
        let mut shared = reactor.shared.borrow_mut();
        shared.check()?;
        shared.capacity(backlog)?;
        let lease = shared.ports.listen(shared.queue_id, port)?;
        let mut handles = Vec::with_capacity(backlog);
        for _ in 0..backlog {
            let mut socket = options.socket()?;
            socket.listen(port).map_err(io::Error::other)?;
            handles.push(shared.add_socket(socket, lease.clone()));
        }
        Ok(Self {
            reactor: reactor.clone(),
            handles,
            port,
            options,
        })
    }

    /// Wait for a connection and replenish its listening slot before returning the stream.
    pub async fn accept(&mut self) -> io::Result<TcpStream> {
        poll_fn(|cx| self.poll_accept(cx)).await
    }

    fn poll_accept(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<TcpStream>> {
        let mut shared = self.reactor.shared.borrow_mut();
        shared.check()?;
        for handle in &mut self.handles {
            let socket = shared.sockets.get_mut::<tcp::Socket>(*handle);
            if matches!(socket.state(), State::Established | State::CloseWait) {
                // Reserve the replacement before transferring the accepted socket.
                shared.capacity(1)?;
                let mut replacement = self.options.socket()?;
                replacement.listen(self.port).map_err(io::Error::other)?;
                let accepted = *handle;
                let lease = shared.port_leases[&accepted].clone();
                *handle = shared.add_socket(replacement, lease);
                return Poll::Ready(Ok(TcpStream {
                    reactor: self.reactor.clone(),
                    handle: accepted,
                    write_closed: false,
                }));
            }
            if !socket.is_open() {
                socket.listen(self.port).map_err(io::Error::other)?;
            }
            socket.register_recv_waker(cx.waker());
        }
        Poll::Pending
    }
}

impl Drop for TcpListener {
    fn drop(&mut self) {
        let mut shared = self.reactor.shared.borrow_mut();
        for handle in self.handles.drain(..) {
            shared.retire(handle, true);
        }
    }
}

/// A single-owner, thread-local stream implementing futures-io traits.
///
/// For Tokio I/O, wrap the stream with `tokio_util::compat::FuturesAsyncReadCompatExt::compat`.
/// It remains thread-local; use `LocalSet`/`spawn_local`, not `tokio::spawn`.
///
/// Dropping a stream starts a bounded graceful close. Dropping a pending
/// connect aborts its socket. `poll_close` closes only the write half, allowing
/// reads until the peer sends EOF. No operation holds a borrow across an await.
pub struct TcpStream {
    reactor: ReactorHandle,
    handle: SocketHandle,
    write_closed: bool,
}

impl TcpStream {
    /// Actively connect, reserving an exclusive ephemeral port in the reactor's
    /// shared registry. Cancellation releases the partially connected socket and
    /// its reservation through the reactor's bounded cleanup path.
    /// ARP-sharing multi-queue reactors require an explicit RSS placement policy;
    /// without one they return `Unsupported` before allocating a socket or port.
    pub async fn connect(
        reactor: &ReactorHandle,
        remote: SocketAddrV4,
        options: TcpOptions,
    ) -> io::Result<Self> {
        let (handle, started) = {
            let mut shared = reactor.shared.borrow_mut();
            shared.check()?;
            if !shared.active_open_supported && shared.rss.is_none() {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "multi-queue active-open steering is not configured",
                ));
            }
            shared.capacity(1)?;
            let mut socket = options.socket()?;
            let local = shared
                .interface
                .get_source_address_ipv4(remote.ip())
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::AddrNotAvailable,
                        "reactor has no IPv4 source address",
                    )
                })?;
            let lease = if let Some(rss) = &shared.rss {
                rss.check_unchanged()?;
                let selector = rss.selector(SocketAddrV4::new(local, 0), remote);
                shared.ports.connect_matching(shared.queue_id, |port| {
                    selector.queue(port) == shared.queue_id
                })?
            } else {
                shared.ports.connect(shared.queue_id)?
            };
            socket
                .connect(
                    shared.interface.context(),
                    (*remote.ip(), remote.port()),
                    (local, lease.port()),
                )
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
            shared.notify();
            (shared.add_socket(socket, lease), shared.stack_time)
        };
        let stream = Self {
            reactor: reactor.clone(),
            handle,
            write_closed: false,
        };
        poll_fn(|cx| {
            let mut shared = stream.reactor.shared.borrow_mut();
            shared.check()?;
            let socket = shared.sockets.get_mut::<tcp::Socket>(stream.handle);
            match socket.state() {
                State::Established | State::CloseWait => Poll::Ready(Ok(())),
                State::Closed => {
                    let kind = if options.timeout.is_some_and(|timeout| {
                        Duration::from_micros((shared.stack_time - started).total_micros())
                            >= timeout
                    }) {
                        io::ErrorKind::TimedOut
                    } else {
                        io::ErrorKind::ConnectionRefused
                    };
                    Poll::Ready(Err(io::Error::new(kind, "TCP connection failed")))
                }
                _ => {
                    socket.register_recv_waker(cx.waker());
                    Poll::Pending
                }
            }
        })
        .await?;
        Ok(stream)
    }

    /// Query the local IPv4 endpoint while the TCP socket is active.
    pub fn local_addr(&self) -> io::Result<SocketAddrV4> {
        let shared = self.reactor.shared.borrow();
        shared.check()?;
        let endpoint = shared
            .sockets
            .get::<tcp::Socket>(self.handle)
            .local_endpoint()
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotConnected,
                    "TCP local address is unavailable",
                )
            })?;
        let IpAddress::Ipv4(address) = endpoint.addr;
        Ok(SocketAddrV4::new(address, endpoint.port))
    }

    /// Query the remote IPv4 endpoint while the TCP socket is active.
    pub fn peer_addr(&self) -> io::Result<SocketAddrV4> {
        let shared = self.reactor.shared.borrow();
        shared.check()?;
        let endpoint = shared
            .sockets
            .get::<tcp::Socket>(self.handle)
            .remote_endpoint()
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotConnected, "TCP peer is unavailable")
            })?;
        let IpAddress::Ipv4(address) = endpoint.addr;
        Ok(SocketAddrV4::new(address, endpoint.port))
    }
}

impl AsyncRead for TcpStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        if buffer.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let mut shared = self.reactor.shared.borrow_mut();
        shared.check()?;
        let socket = shared.sockets.get_mut::<tcp::Socket>(self.handle);
        match socket.recv_slice(buffer) {
            Ok(0) => {
                socket.register_recv_waker(cx.waker());
                Poll::Pending
            }
            Ok(length) => {
                shared.notify();
                Poll::Ready(Ok(length))
            }
            Err(RecvError::Finished) => Poll::Ready(Ok(0)),
            Err(RecvError::InvalidState) => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::ConnectionReset,
                "TCP receive aborted",
            ))),
        }
    }
}

impl AsyncWrite for TcpStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        if data.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let mut shared = self.reactor.shared.borrow_mut();
        shared.check()?;
        let socket = shared.sockets.get_mut::<tcp::Socket>(self.handle);
        if self.write_closed || !socket.may_send() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "TCP write half is closed",
            )));
        }
        match socket.send_slice(data) {
            Ok(0) => {
                socket.register_send_waker(cx.waker());
                Poll::Pending
            }
            Ok(length) => {
                shared.notify();
                Poll::Ready(Ok(length))
            }
            Err(error) => Poll::Ready(Err(io::Error::new(io::ErrorKind::BrokenPipe, error))),
        }
    }

    /// Flush waits until all queued bytes are acknowledged, not merely enqueued.
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut shared = self.reactor.shared.borrow_mut();
        shared.check()?;
        let socket = shared.sockets.get_mut::<tcp::Socket>(self.handle);
        if socket.state() == State::Closed {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::ConnectionReset,
                "TCP flush aborted",
            )));
        }
        if socket.send_queue() == 0 {
            Poll::Ready(Ok(()))
        } else {
            socket.register_send_waker(cx.waker());
            Poll::Pending
        }
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.write_closed {
            return Poll::Ready(Ok(()));
        }
        match self.as_mut().poll_flush(cx) {
            Poll::Ready(Ok(())) => {
                let mut shared = self.reactor.shared.borrow_mut();
                shared.sockets.get_mut::<tcp::Socket>(self.handle).close();
                shared.notify();
                drop(shared);
                self.write_closed = true;
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

impl Drop for TcpStream {
    fn drop(&mut self) {
        let mut shared = self.reactor.shared.borrow_mut();
        let state = shared.sockets.get::<tcp::Socket>(self.handle).state();
        shared.retire(
            self.handle,
            matches!(state, State::SynSent | State::SynReceived),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::Shared;
    use smoltcp::{
        iface::{Config, Interface},
        phy::{Loopback, Medium},
        time::Instant as StackInstant,
        wire::{EthernetAddress, IpCidr, Ipv4Address},
    };
    use std::{
        cell::RefCell,
        future::Future,
        net::Ipv4Addr,
        rc::Rc,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Wake, Waker},
        time::Instant,
    };

    struct TestNetwork {
        reactor: ReactorHandle,
        device: Loopback,
        millis: i64,
    }

    impl TestNetwork {
        fn new() -> Self {
            Self::with_ports(0, PortRegistry::default())
        }

        fn with_ports(queue: u32, ports: PortRegistry) -> Self {
            let mut device = Loopback::new(Medium::Ethernet);
            let mut interface = Interface::new(
                Config::new(EthernetAddress([2, 0, 0, 0, 0, 1]).into()),
                &mut device,
                StackInstant::from_millis(0),
            );
            interface.update_ip_addrs(|addresses| {
                addresses
                    .push(IpCidr::new(Ipv4Address::new(192, 0, 2, 2).into(), 24))
                    .unwrap();
            });
            Self {
                reactor: ReactorHandle {
                    shared: Rc::new(RefCell::new(Shared::with_ports(interface, queue, ports))),
                },
                device,
                millis: 0,
            }
        }

        fn tick(&mut self) {
            self.millis += 1;
            let mut shared = self.reactor.shared.borrow_mut();
            let Shared {
                interface, sockets, ..
            } = &mut *shared;
            interface.poll(
                StackInstant::from_millis(self.millis),
                &mut self.device,
                sockets,
            );
            shared.reap().unwrap();
        }

        fn pair(&mut self) -> (TcpStream, TcpStream) {
            let options = TcpOptions {
                buffer_size: 64,
                ..TcpOptions::default()
            };
            let port = 8000 + self.millis as u16;
            let mut listener = TcpListener::bind(&self.reactor, port, 1, options).unwrap();
            let mut cx = Context::from_waker(Waker::noop());
            // Cancel a pending accept before a connection exists.
            {
                let mut accept = Box::pin(listener.accept());
                assert!(accept.as_mut().poll(&mut cx).is_pending());
            }
            let reactor = self.reactor.clone();
            let mut connect = Box::pin(TcpStream::connect(
                &reactor,
                SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 2), port),
                options,
            ));
            for _ in 0..20 {
                if let Poll::Ready(result) = connect.as_mut().poll(&mut cx) {
                    let client = result.unwrap();
                    for _ in 0..20 {
                        if let Poll::Ready(result) = listener.poll_accept(&mut cx) {
                            return (client, result.unwrap());
                        }
                        self.tick();
                    }
                    panic!("server did not consume the final handshake ACK");
                }
                self.tick();
            }
            panic!("test handshake did not finish");
        }
    }

    #[test]
    fn multi_queue_connect_requires_reverse_steering_without_allocating_a_socket() {
        let network = TestNetwork::new();
        network.reactor.shared.borrow_mut().active_open_supported = false;
        network.reactor.shared.borrow_mut().udp_rss =
            Some(crate::udp::RssConfig::from_verified_parameters(vec![0; 16], vec![0]).unwrap());
        let mut connect = Box::pin(TcpStream::connect(
            &network.reactor,
            SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 8001),
            TcpOptions::default(),
        ));
        let mut cx = Context::from_waker(Waker::noop());
        match connect.as_mut().poll(&mut cx) {
            Poll::Ready(Err(error)) => assert_eq!(error.kind(), io::ErrorKind::Unsupported),
            _ => panic!("multi-queue connect must fail before sending a SYN"),
        }
        assert_eq!(network.reactor.socket_count(), 0);
    }

    #[test]
    fn shared_registry_excludes_listener_ports_and_retains_cancelled_connects_until_reaped() {
        let ports = PortRegistry::default();
        let mut first = TestNetwork::with_ports(7, ports.clone());
        let second = TestNetwork::with_ports(2, ports);
        let rss = RssConfig::from_verified_parameters(vec![0x6d; 16], vec![7, 2]).unwrap();
        first.reactor.shared.borrow_mut().active_open_supported = false;
        first.reactor.shared.borrow_mut().rss = Some(rss.clone());
        let mut cx = Context::from_waker(Waker::noop());
        let options = TcpOptions::default();
        let _first_listener = TcpListener::bind(&first.reactor, 49152, 1, options).unwrap();
        let _second_listener = TcpListener::bind(&second.reactor, 49152, 1, options).unwrap();
        let remote = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 2), 8000);
        let reactor = first.reactor.clone();
        let mut connect = Box::pin(TcpStream::connect(&reactor, remote, options));
        assert!(connect.as_mut().poll(&mut cx).is_pending());
        let port = {
            let shared = first.reactor.shared.borrow();
            let port = shared
                .sockets
                .iter()
                .find_map(|(_, socket)| {
                    let smoltcp::socket::Socket::Tcp(socket) = socket else {
                        return None;
                    };
                    socket.local_endpoint().map(|endpoint| endpoint.port)
                })
                .unwrap();
            assert_ne!(port, 49152);
            assert_eq!(
                rss.reply_queue(SocketAddrV4::new(*remote.ip(), port), remote),
                7
            );
            port
        };
        assert!(matches!(
            TcpListener::bind(&second.reactor, port, 1, options),
            Err(error) if error.kind() == io::ErrorKind::AddrInUse
        ));
        drop(connect);
        assert!(TcpListener::bind(&second.reactor, port, 1, options).is_err());
        for _ in 0..20 {
            if first.reactor.socket_count() == 1 {
                break;
            }
            first.tick();
        }
        assert_eq!(first.reactor.socket_count(), 1);
        TcpListener::bind(&second.reactor, port, 1, options).unwrap();
    }

    #[test]
    fn no_rss_eligible_port_fails_without_reserving_or_creating_a_socket() {
        let network = TestNetwork::with_ports(2, PortRegistry::default());
        let mut shared = network.reactor.shared.borrow_mut();
        shared.active_open_supported = false;
        shared.rss = Some(RssConfig::from_verified_parameters(vec![0; 16], vec![7, 2]).unwrap());
        drop(shared);
        let mut connect = Box::pin(TcpStream::connect(
            &network.reactor,
            SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 8001),
            TcpOptions::default(),
        ));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(
            connect.as_mut().poll(&mut cx),
            Poll::Ready(Err(error)) if error.kind() == io::ErrorKind::AddrNotAvailable
        ));
        assert_eq!(network.reactor.socket_count(), 0);
        TcpListener::bind(&network.reactor, 49152, 1, TcpOptions::default()).unwrap();
    }

    #[test]
    fn connect_selects_the_destination_subnet_source_for_socket_and_rss() {
        let local = Ipv4Addr::new(198, 51, 100, 2);
        let remote = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 1), 8001);
        for rss_enabled in [false, true] {
            let network = TestNetwork::with_ports(7, PortRegistry::default());
            let config = RssConfig::from_verified_parameters(vec![0x6d; 16], vec![7, 2]).unwrap();
            {
                let mut shared = network.reactor.shared.borrow_mut();
                shared.interface.update_ip_addrs(|addresses| {
                    addresses.push(IpCidr::new(local.into(), 24)).unwrap();
                });
                if rss_enabled {
                    shared.active_open_supported = false;
                    shared.rss = Some(config.clone());
                }
            }
            let mut connect = Box::pin(TcpStream::connect(
                &network.reactor,
                remote,
                TcpOptions::default(),
            ));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(connect.as_mut().poll(&mut cx).is_pending());
            let shared = network.reactor.shared.borrow();
            let endpoint = shared
                .sockets
                .iter()
                .find_map(|(_, socket)| {
                    let smoltcp::socket::Socket::Tcp(socket) = socket else {
                        return None;
                    };
                    socket.local_endpoint()
                })
                .unwrap();
            assert_eq!(endpoint.addr, IpAddress::Ipv4(local));
            if rss_enabled {
                assert_eq!(
                    config.reply_queue(SocketAddrV4::new(local, endpoint.port), remote),
                    7
                );
            }
        }
    }

    #[test]
    fn accepted_stream_keeps_listener_reservation_and_time_wait_leaves_a_hold_down() {
        let ports = PortRegistry::default();
        let mut network = TestNetwork::with_ports(0, ports.clone());
        let other = TestNetwork::with_ports(7, ports.clone());
        let (mut client, mut server) = network.pair();
        for _ in 0..5 {
            network.tick();
        }
        assert_eq!(network.reactor.socket_count(), 2);
        let mut cx = Context::from_waker(Waker::noop());
        let listener_port = client.peer_addr().unwrap().port();
        assert!(
            TcpListener::bind(&network.reactor, listener_port, 1, TcpOptions::default(),).is_err()
        );
        // A different queue can still join the same passive service.
        let listener =
            TcpListener::bind(&other.reactor, listener_port, 1, TcpOptions::default()).unwrap();
        drop(listener);
        assert!(matches!(
            Pin::new(&mut client).poll_close(&mut cx),
            Poll::Ready(Ok(()))
        ));
        for _ in 0..5 {
            network.tick();
        }
        assert!(matches!(
            Pin::new(&mut server).poll_close(&mut cx),
            Poll::Ready(Ok(()))
        ));
        for _ in 0..5 {
            network.tick();
        }
        let port = {
            let shared = network.reactor.shared.borrow();
            assert_eq!(
                shared.sockets.get::<tcp::Socket>(client.handle).state(),
                State::TimeWait
            );
            shared.port_leases[&client.handle].port()
        };
        drop(client);
        drop(server);
        for _ in 0..5 {
            network.tick();
        }
        assert_eq!(network.reactor.socket_count(), 0);
        assert!(matches!(
            TcpListener::bind(&other.reactor, port, 1, TcpOptions::default()),
            Err(error) if error.kind() == io::ErrorKind::AddrInUse
        ));
    }

    #[test]
    fn stack_timeout_and_reset_submission_preserve_the_port_hold() {
        let ports = PortRegistry::default();
        let mut network = TestNetwork::with_ports(0, ports.clone());
        let (client, server) = network.pair();
        for _ in 0..5 {
            network.tick();
        }
        let handle = client.handle;
        let port = client.local_addr().unwrap().port();
        {
            let mut shared = network.reactor.shared.borrow_mut();
            shared
                .sockets
                .get_mut::<tcp::Socket>(handle)
                .set_timeout(Some(StackDuration::from_secs(1)));
            shared
                .sockets
                .get_mut::<tcp::Socket>(server.handle)
                .set_timeout(None);
        }
        drop(client);
        {
            let mut shared = network.reactor.shared.borrow_mut();
            let Shared {
                interface, sockets, ..
            } = &mut *shared;
            interface.poll_egress(
                StackInstant::from_millis(network.millis + 1),
                &mut network.device,
                sockets,
            );
            assert_eq!(sockets.get::<tcp::Socket>(handle).state(), State::FinWait1);
            interface.poll_egress(
                StackInstant::from_millis(network.millis + 2001),
                &mut network.device,
                sockets,
            );
            let socket = sockets.get::<tcp::Socket>(handle);
            assert_eq!(socket.state(), State::Closed);
            assert!(socket.remote_endpoint().is_none());
            assert!(shared.port_leases.contains_key(&handle));
            shared
                .reap_at(Instant::now() + Duration::from_secs(2))
                .unwrap();
            assert!(shared.sockets.iter().all(|(stored, _)| stored != handle));
            assert!(!shared.port_leases.contains_key(&handle));
        }
        assert!(matches!(
            ports.listen(7, port),
            Err(error) if error.kind() == io::ErrorKind::AddrInUse
        ));
    }

    #[test]
    fn expired_close_preserves_other_streams_and_reset_ownership() {
        for (timeout, budget) in [
            (Some(StackDuration::from_secs(1)), Duration::from_secs(1)),
            (None, Duration::from_secs(10)),
        ] {
            let mut network = TestNetwork::new();
            let (mut client, server) = network.pair();
            let (mut live_client, mut live_server) = network.pair();
            let handle = server.handle;
            let port = server.local_addr().unwrap().port();
            let mut cx = Context::from_waker(Waker::noop());
            assert!(matches!(
                Pin::new(&mut client).poll_close(&mut cx),
                Poll::Ready(Ok(()))
            ));
            for _ in 0..5 {
                network.tick();
            }
            network
                .reactor
                .shared
                .borrow_mut()
                .sockets
                .get_mut::<tcp::Socket>(handle)
                .set_timeout(timeout);
            drop(server);
            let now = Instant::now();
            {
                let mut shared = network.reactor.shared.borrow_mut();
                shared.reap_at(now + budget / 2).unwrap();
                assert_eq!(
                    shared.sockets.get::<tcp::Socket>(handle).state(),
                    State::LastAck
                );
                shared
                    .reap_at(now + budget + Duration::from_millis(1))
                    .unwrap();
                shared
                    .reap_at(now + budget + Duration::from_secs(1))
                    .unwrap();
                let socket = shared.sockets.get::<tcp::Socket>(handle);
                assert_eq!(socket.state(), State::Closed);
                assert!(socket.remote_endpoint().is_some());
                assert!(shared.port_leases.contains_key(&handle));
                assert_eq!(shared.sockets.iter().count(), 4);
                shared.check().unwrap();
            }
            network.tick();
            assert!(
                network
                    .reactor
                    .shared
                    .borrow()
                    .sockets
                    .iter()
                    .all(|(stored, _)| stored != handle)
            );
            assert!(matches!(
                TcpListener::bind(&network.reactor, port, 1, TcpOptions::default()),
                Err(error) if error.kind() == io::ErrorKind::AddrInUse
            ));
            assert!(matches!(
                Pin::new(&mut live_client).poll_write(&mut cx, b"alive"),
                Poll::Ready(Ok(5))
            ));
            for _ in 0..5 {
                network.tick();
            }
            let mut reply = [0; 5];
            assert!(matches!(
                Pin::new(&mut live_server).poll_read(&mut cx, &mut reply),
                Poll::Ready(Ok(5))
            ));
            assert_eq!(&reply, b"alive");
        }
    }

    #[test]
    fn invalid_connect_and_listener_setup_roll_back_reservations() {
        let ports = PortRegistry::default();
        let network = TestNetwork::with_ports(0, ports.clone());
        let other = TestNetwork::with_ports(7, ports);
        let mut cx = Context::from_waker(Waker::noop());
        let mut connect = Box::pin(TcpStream::connect(
            &network.reactor,
            SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 0),
            TcpOptions::default(),
        ));
        assert!(matches!(
            connect.as_mut().poll(&mut cx),
            Poll::Ready(Err(_))
        ));
        TcpListener::bind(&other.reactor, 49152, 1, TcpOptions::default()).unwrap();
        assert!(
            TcpListener::bind(
                &network.reactor,
                8000,
                1,
                TcpOptions {
                    buffer_size: 0,
                    ..TcpOptions::default()
                },
            )
            .is_err()
        );
        assert_eq!(network.reactor.socket_count(), 0);
        TcpListener::bind(&network.reactor, 8000, 1, TcpOptions::default()).unwrap();
    }

    struct WakeCount(AtomicUsize);

    impl Wake for WakeCount {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn pending_write_and_flush_preserve_bytes_and_wake_after_ack() {
        let mut network = TestNetwork::new();
        let (mut client, mut server) = network.pair();
        let count = Arc::new(WakeCount(AtomicUsize::new(0)));
        let waker = Waker::from(count.clone());
        let mut cx = Context::from_waker(&waker);
        let data = [42; 96];
        assert!(matches!(
            Pin::new(&mut client).poll_write(&mut cx, &data),
            Poll::Ready(Ok(64))
        ));
        assert!(
            Pin::new(&mut client)
                .poll_write(&mut cx, &data[64..])
                .is_pending()
        );
        assert!(Pin::new(&mut client).poll_flush(&mut cx).is_pending());
        for _ in 0..5 {
            network.tick();
        }
        let mut received = [0; 96];
        assert!(matches!(
            Pin::new(&mut server).poll_read(&mut cx, &mut received),
            Poll::Ready(Ok(64))
        ));
        assert_eq!(&received[..64], &data[..64]);
        for _ in 0..5 {
            network.tick();
        }
        assert!(count.0.load(Ordering::SeqCst) > 0);
        assert!(matches!(
            Pin::new(&mut client).poll_flush(&mut cx),
            Poll::Ready(Ok(()))
        ));
        assert!(matches!(
            Pin::new(&mut client).poll_write(&mut cx, &data[64..]),
            Poll::Ready(Ok(32))
        ));
        for _ in 0..5 {
            network.tick();
        }
        assert!(matches!(
            Pin::new(&mut server).poll_read(&mut cx, &mut received),
            Poll::Ready(Ok(32))
        ));
        assert_eq!(&received[..32], &data[64..]);
    }

    #[test]
    fn write_half_close_preserves_read_half_and_reset_is_not_eof() {
        let mut network = TestNetwork::new();
        let (mut client, mut server) = network.pair();
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(
            Pin::new(&mut server).poll_close(&mut cx),
            Poll::Ready(Ok(()))
        ));
        for _ in 0..5 {
            network.tick();
        }
        let mut buffer = [0; 64];
        assert!(matches!(
            Pin::new(&mut client).poll_read(&mut cx, &mut buffer),
            Poll::Ready(Ok(0))
        ));
        assert!(matches!(
            Pin::new(&mut client).poll_write(&mut cx, b"after-fin"),
            Poll::Ready(Ok(9))
        ));
        for _ in 0..5 {
            network.tick();
        }
        assert!(matches!(
            Pin::new(&mut server).poll_read(&mut cx, &mut buffer),
            Poll::Ready(Ok(9))
        ));
        assert_eq!(&buffer[..9], b"after-fin");
        assert!(
            matches!(Pin::new(&mut server).poll_write(&mut cx, b"x"), Poll::Ready(Err(error)) if error.kind() == io::ErrorKind::BrokenPipe)
        );

        let (mut client, mut server) = network.pair();
        network
            .reactor
            .shared
            .borrow_mut()
            .sockets
            .get_mut::<tcp::Socket>(client.handle)
            .abort();
        for _ in 0..5 {
            network.tick();
        }
        assert!(
            matches!(Pin::new(&mut server).poll_read(&mut cx, &mut buffer), Poll::Ready(Err(error)) if error.kind() == io::ErrorKind::ConnectionReset)
        );
        // Empty I/O is still a no-op, not an EOF/reset probe.
        assert!(matches!(
            Pin::new(&mut client).poll_read(&mut cx, &mut []),
            Poll::Ready(Ok(0))
        ));
        assert!(matches!(
            Pin::new(&mut client).poll_write(&mut cx, &[]),
            Poll::Ready(Ok(0))
        ));
    }

    #[test]
    fn cancelled_read_replaces_its_waker_without_consuming_bytes() {
        let mut network = TestNetwork::new();
        let (mut client, mut server) = network.pair();
        let old = Arc::new(WakeCount(AtomicUsize::new(0)));
        let new = Arc::new(WakeCount(AtomicUsize::new(0)));
        let old_waker = Waker::from(old.clone());
        let new_waker = Waker::from(new.clone());
        let mut old_cx = Context::from_waker(&old_waker);
        let mut new_cx = Context::from_waker(&new_waker);
        let mut buffer = [0; 64];
        assert!(
            Pin::new(&mut server)
                .poll_read(&mut old_cx, &mut buffer)
                .is_pending()
        );
        assert!(
            Pin::new(&mut server)
                .poll_read(&mut new_cx, &mut buffer)
                .is_pending()
        );
        assert!(matches!(
            Pin::new(&mut client).poll_write(&mut new_cx, b"preserved"),
            Poll::Ready(Ok(9))
        ));
        for _ in 0..5 {
            network.tick();
        }
        assert_eq!(old.0.load(Ordering::SeqCst), 0);
        assert!(new.0.load(Ordering::SeqCst) > 0);
        assert!(matches!(
            Pin::new(&mut server).poll_read(&mut new_cx, &mut buffer),
            Poll::Ready(Ok(9))
        ));
        assert_eq!(&buffer[..9], b"preserved");
    }

    #[test]
    fn reactor_failure_wakes_pending_io_and_prevents_new_sockets() {
        let mut network = TestNetwork::new();
        let (mut client, _server) = network.pair();
        let count = Arc::new(WakeCount(AtomicUsize::new(0)));
        let waker = Waker::from(count.clone());
        let mut cx = Context::from_waker(&waker);
        let mut buffer = [0; 1];
        assert!(
            Pin::new(&mut client)
                .poll_read(&mut cx, &mut buffer)
                .is_pending()
        );
        network
            .reactor
            .shared
            .borrow_mut()
            .fail("injected device failure".into());
        assert!(count.0.load(Ordering::SeqCst) > 0);
        assert!(
            matches!(Pin::new(&mut client).poll_read(&mut cx, &mut buffer), Poll::Ready(Err(error)) if error.kind() == io::ErrorKind::BrokenPipe && error.to_string().contains("injected device failure"))
        );
        assert!(
            matches!(TcpListener::bind(&network.reactor, 8001, 1, TcpOptions::default()), Err(error) if error.kind() == io::ErrorKind::BrokenPipe)
        );
    }

    #[test]
    fn cancelling_connect_aborts_it_and_invalid_options_leave_no_sockets() {
        let network = TestNetwork::new();
        let remote = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 8000);
        let mut cx = Context::from_waker(Waker::noop());
        {
            let mut connect = Box::pin(TcpStream::connect(
                &network.reactor,
                remote,
                TcpOptions::default(),
            ));
            assert!(connect.as_mut().poll(&mut cx).is_pending());
            assert_eq!(network.reactor.socket_count(), 1);
        }
        let shared = network.reactor.shared.borrow();
        assert!(shared.sockets.iter().all(|(_, socket)| {
            let smoltcp::socket::Socket::Tcp(socket) = socket else {
                return false;
            };
            socket.state() == State::Closed
        }));
        drop(shared);
        for options in [
            TcpOptions {
                buffer_size: 0,
                ..TcpOptions::default()
            },
            TcpOptions {
                timeout: Some(Duration::ZERO),
                ..TcpOptions::default()
            },
            TcpOptions {
                timeout: Some(Duration::from_nanos(999_999)),
                ..TcpOptions::default()
            },
            TcpOptions {
                timeout: Some(Duration::MAX),
                ..TcpOptions::default()
            },
        ] {
            let mut connect = Box::pin(TcpStream::connect(&network.reactor, remote, options));
            assert!(
                matches!(connect.as_mut().poll(&mut cx), Poll::Ready(Err(error)) if error.kind() == io::ErrorKind::InvalidInput)
            );
        }
        assert!(matches!(
            TcpListener::bind(&network.reactor, 8001, usize::MAX, TcpOptions::default()),
            Err(error) if error.kind() == io::ErrorKind::OutOfMemory
        ));
        assert_eq!(network.reactor.socket_count(), 1);
    }
}
