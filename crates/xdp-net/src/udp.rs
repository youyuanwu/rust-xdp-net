//! Bounded, thread-local async IPv4 datagrams. The owning reactor must be running.

use std::{
    future::poll_fn,
    io,
    net::SocketAddrV4,
    task::{Context, Poll},
};

use smoltcp::{
    iface::SocketHandle,
    socket::{
        Socket,
        udp::{self, RecvError, SendError},
    },
};

use crate::{MAX_PACKET_SIZE, runtime::ReactorHandle};

pub use smoltcp::socket::udp::UdpMetadata;

/// Maximum unfragmented UDP payload for this device's untagged 1500-byte IP MTU.
pub const MAX_DATAGRAM_SIZE: usize = MAX_PACKET_SIZE - 14 - 20 - 8;
const FIRST_EPHEMERAL: u16 = 49152;

/// Independently bounded packet metadata slots and payload bytes per direction.
///
/// Each count must be 1..=1024 and each byte capacity 1..=1048576. Empty
/// datagrams consume packet slots even though they consume no payload bytes.
#[derive(Clone, Copy, Debug)]
pub struct UdpOptions {
    pub rx_packets: usize,
    pub tx_packets: usize,
    pub rx_bytes: usize,
    pub tx_bytes: usize,
}

impl Default for UdpOptions {
    fn default() -> Self {
        Self {
            rx_packets: 16,
            tx_packets: 16,
            rx_bytes: 16 * MAX_DATAGRAM_SIZE,
            tx_bytes: 16 * MAX_DATAGRAM_SIZE,
        }
    }
}

impl UdpOptions {
    fn socket(self) -> io::Result<udp::Socket<'static>> {
        if !(1..=1024).contains(&self.rx_packets)
            || !(1..=1024).contains(&self.tx_packets)
            || !(1..=1024 * 1024).contains(&self.rx_bytes)
            || !(1..=1024 * 1024).contains(&self.tx_bytes)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "UDP packet capacities must be 1..=1024 and byte capacities 1..=1048576",
            ));
        }
        Ok(udp::Socket::new(
            udp::PacketBuffer::new(
                vec![udp::PacketMetadata::EMPTY; self.rx_packets],
                vec![0; self.rx_bytes],
            ),
            udp::PacketBuffer::new(
                vec![udp::PacketMetadata::EMPTY; self.tx_packets],
                vec![0; self.tx_bytes],
            ),
        ))
    }
}

/// A single-owner, thread-local UDP socket, without stream I/O traits.
///
/// Operations take `&mut self` so multiple same-direction waiters cannot
/// overwrite smoltcp's waker. No borrow is held across an await. Sends enqueue
/// whole datagrams, not delivery acknowledgments; UDP has no automatic retry.
/// Use application deadlines for receives. Close/drop immediately discards
/// queued RX/TX datagrams and releases the port, without a TCP reuse hold.
pub struct UdpSocket {
    reactor: ReactorHandle,
    handle: Option<SocketHandle>,
}

impl UdpSocket {
    /// Bind the reactor's first IPv4 address, allocating an ephemeral port for 0.
    ///
    /// UDP ports are exclusive within this reactor, independent of TCP ports.
    /// UDP and TCP share the reactor's 128-socket limit. ARP-sharing multi-queue
    /// reactors return `Unsupported`, even with TCP RSS configured, before
    /// allocating any socket or buffer; use [`Self::bind_server`] only for a
    /// steered fixed-port service. No kernel socket or route is created.
    pub fn bind(reactor: &ReactorHandle, port: u16, options: UdpOptions) -> io::Result<Self> {
        Self::bind_with_mode(reactor, port, options, false)
    }

    /// Opt in to a fixed-port UDP service, including on ARP-sharing workers.
    ///
    /// Bind the same nonzero service port on every receiving worker. The
    /// deployment must keep each flow's ingress on one queue and all network
    /// ARP on queue zero. Reply only from the socket/worker that received the
    /// request; arbitrary outbound destinations are not receive-placement safe.
    /// This contract is not enforced by `send_to`, and no steering is installed.
    /// TCP RSS settings do not establish UDP placement. Ordinary [`Self::bind`]
    /// remains guarded on these workers, including fixed-port clients.
    pub fn bind_server(
        reactor: &ReactorHandle,
        port: u16,
        options: UdpOptions,
    ) -> io::Result<Self> {
        if port == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "UDP server port must be nonzero",
            ));
        }
        Self::bind_with_mode(reactor, port, options, true)
    }

    fn bind_with_mode(
        reactor: &ReactorHandle,
        port: u16,
        options: UdpOptions,
        server: bool,
    ) -> io::Result<Self> {
        let mut shared = reactor.shared.borrow_mut();
        shared.check()?;
        if !shared.udp_supported && !server {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "multi-queue UDP bind requires bind_server and verified service steering",
            ));
        }
        shared.capacity(1)?;
        let local = shared.interface.ipv4_addr().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::AddrNotAvailable,
                "reactor has no IPv4 address",
            )
        })?;
        let in_use = |port| {
            shared.sockets.iter().any(|(_, socket)| {
                matches!(socket, Socket::Udp(socket) if socket.endpoint().port == port)
            })
        };
        let port = if port == 0 {
            (FIRST_EPHEMERAL..=u16::MAX)
                .find(|port| !in_use(*port))
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::AddrNotAvailable,
                        "no ephemeral UDP port available",
                    )
                })?
        } else {
            if in_use(port) {
                return Err(io::Error::new(
                    io::ErrorKind::AddrInUse,
                    format!("UDP port {port} is already bound"),
                ));
            }
            port
        };
        let mut socket = options.socket()?;
        socket.bind((local, port)).map_err(io::Error::other)?;
        let handle = shared.sockets.add(socket);
        Ok(Self {
            reactor: reactor.clone(),
            handle: Some(handle),
        })
    }

    fn handle(&self) -> io::Result<SocketHandle> {
        self.handle
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotConnected, "UDP socket is closed"))
    }

    pub fn local_addr(&self) -> io::Result<SocketAddrV4> {
        let shared = self.reactor.shared.borrow();
        shared.check()?;
        let endpoint = shared.sockets.get::<udp::Socket>(self.handle()?).endpoint();
        let Some(smoltcp::wire::IpAddress::Ipv4(address)) = endpoint.addr else {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "UDP socket is closed",
            ));
        };
        Ok(SocketAddrV4::new(address, endpoint.port))
    }

    /// Queue an entire unicast datagram locally, waiting only for TX capacity.
    ///
    /// Success does not promise transmission or delivery. Empty payloads are
    /// valid. Payloads larger than the MTU or total TX byte capacity fail
    /// immediately with `InvalidInput`. Cancellation while waiting enqueues
    /// nothing. Neighbor discovery and gateway routing use the existing stack.
    pub async fn send_to(&mut self, data: &[u8], peer: SocketAddrV4) -> io::Result<usize> {
        poll_fn(|cx| self.poll_send_to(cx, data, peer)).await
    }

    pub fn poll_send_to(
        &mut self,
        cx: &mut Context<'_>,
        data: &[u8],
        peer: SocketAddrV4,
    ) -> Poll<io::Result<usize>> {
        match self.try_send_to(data, peer) {
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                let mut shared = self.reactor.shared.borrow_mut();
                let handle = self.handle()?;
                let socket = shared.sockets.get_mut::<udp::Socket>(handle);
                socket.register_send_waker(cx.waker());
                let queued = socket.send_queue();
                if queued > 0 {
                    shared
                        .udp_send_waiters
                        .insert(handle, (queued, cx.waker().clone()));
                }
                Poll::Pending
            }
            result => Poll::Ready(result),
        }
    }

    /// Queue a datagram immediately, or return `WouldBlock` on TX pressure.
    pub fn try_send_to(&mut self, data: &[u8], peer: SocketAddrV4) -> io::Result<usize> {
        let mut shared = self.reactor.shared.borrow_mut();
        shared.check()?;
        let address = peer.ip();
        if peer.port() == 0
            || address.is_unspecified()
            || address.is_multicast()
            || address.is_broadcast()
            || address.is_loopback()
            || shared
                .interface
                .ip_addrs()
                .iter()
                .any(|cidr| matches!(cidr, smoltcp::wire::IpCidr::Ipv4(cidr) if cidr.broadcast() == Some(*address)))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "UDP destination must be a unicast IPv4 address with a nonzero port",
            ));
        }
        let handle = self.handle()?;
        shared.udp_send_waiters.remove(&handle);
        let socket = shared.sockets.get_mut::<udp::Socket>(handle);
        if data.len() > MAX_DATAGRAM_SIZE || data.len() > socket.payload_send_capacity() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "UDP datagram exceeds the MTU or TX buffer capacity",
            ));
        }
        socket
            .send_slice(data, (*address, peer.port()))
            .map_err(|error| match error {
                SendError::BufferFull => {
                    io::Error::new(io::ErrorKind::WouldBlock, "UDP TX buffer is full")
                }
                SendError::Unaddressable => io::Error::new(io::ErrorKind::AddrNotAvailable, error),
            })?;
        Ok(data.len())
    }

    /// Receive one whole datagram and its source/local-destination metadata.
    ///
    /// Zero bytes denotes an empty datagram, never EOF. A short application
    /// buffer consumes the datagram and returns `InvalidData` for truncation.
    /// Cancellation while pending consumes nothing. Full RX buffers lose
    /// incoming datagrams without failing the reactor.
    pub async fn recv_from(&mut self, buffer: &mut [u8]) -> io::Result<(usize, UdpMetadata)> {
        poll_fn(|cx| self.poll_recv_from(cx, buffer)).await
    }

    pub fn poll_recv_from(
        &mut self,
        cx: &mut Context<'_>,
        buffer: &mut [u8],
    ) -> Poll<io::Result<(usize, UdpMetadata)>> {
        match self.try_recv_from(buffer) {
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                self.reactor
                    .shared
                    .borrow_mut()
                    .sockets
                    .get_mut::<udp::Socket>(self.handle()?)
                    .register_recv_waker(cx.waker());
                Poll::Pending
            }
            result => Poll::Ready(result),
        }
    }

    pub fn try_recv_from(&mut self, buffer: &mut [u8]) -> io::Result<(usize, UdpMetadata)> {
        let mut shared = self.reactor.shared.borrow_mut();
        shared.check()?;
        shared
            .sockets
            .get_mut::<udp::Socket>(self.handle()?)
            .recv_slice(buffer)
            .map_err(|error| match error {
                RecvError::Exhausted => {
                    io::Error::new(io::ErrorKind::WouldBlock, "UDP RX buffer is empty")
                }
                RecvError::Truncated => {
                    io::Error::new(io::ErrorKind::InvalidData, "UDP datagram was truncated")
                }
            })
    }

    /// Immediately discard queued datagrams, wake waiters, and release the port.
    pub fn close(&mut self) {
        if let Some(handle) = self.handle.take() {
            let mut shared = self.reactor.shared.borrow_mut();
            shared.sockets.get_mut::<udp::Socket>(handle).close();
            shared.remove_socket(handle);
        }
    }
}

impl Drop for UdpSocket {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        runtime::{MAX_SOCKETS, Shared},
        tcp::{RssConfig, TcpListener, TcpOptions},
    };
    use smoltcp::{
        iface::{Config, Interface},
        phy::{Loopback, Medium},
        time::Instant,
        wire::{EthernetAddress, IpAddress, IpCidr},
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
    };

    const LOCAL: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 2);
    const SMALL: UdpOptions = UdpOptions {
        rx_packets: 1,
        tx_packets: 1,
        rx_bytes: MAX_DATAGRAM_SIZE,
        tx_bytes: MAX_DATAGRAM_SIZE,
    };

    struct Network {
        reactor: ReactorHandle,
        device: Loopback,
        millis: i64,
    }

    impl Network {
        fn new() -> Self {
            let mut device = Loopback::new(Medium::Ethernet);
            let mut interface = Interface::new(
                Config::new(EthernetAddress([2, 0, 0, 0, 0, 2]).into()),
                &mut device,
                Instant::ZERO,
            );
            interface.update_ip_addrs(|addresses| {
                addresses.push(IpCidr::new(LOCAL.into(), 24)).unwrap();
            });
            Self {
                reactor: ReactorHandle {
                    shared: Rc::new(RefCell::new(Shared::new(interface))),
                },
                device,
                millis: 0,
            }
        }

        fn tick(&mut self) {
            let mut shared = self.reactor.shared.borrow_mut();
            let Shared {
                interface, sockets, ..
            } = &mut *shared;
            for _ in 0..4 {
                self.millis += 1;
                interface.poll(Instant::from_millis(self.millis), &mut self.device, sockets);
            }
            shared.wake_udp_send_waiters();
            shared.reap().unwrap();
        }

        fn egress(&mut self) {
            self.millis += 1;
            let mut shared = self.reactor.shared.borrow_mut();
            let Shared {
                interface, sockets, ..
            } = &mut *shared;
            interface.poll_egress(Instant::from_millis(self.millis), &mut self.device, sockets);
            shared.wake_udp_send_waiters();
        }

        fn bind(&self, port: u16) -> UdpSocket {
            UdpSocket::bind(&self.reactor, port, SMALL).unwrap()
        }
    }

    struct Wakes(AtomicUsize);

    impl Wake for Wakes {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn tx_padding_reclamation_wakes_a_pending_send_without_idle_spinning() {
        let mut network = Network::new();
        let mut sender = UdpSocket::bind(
            &network.reactor,
            8000,
            UdpOptions {
                tx_packets: 2,
                ..SMALL
            },
        )
        .unwrap();
        let mut receiver = network.bind(8001);
        let peer = receiver.local_addr().unwrap();
        sender.try_send_to(b"warmup", peer).unwrap();
        network.tick();
        receiver.try_recv_from(&mut [0; 6]).unwrap();
        let handle = sender.handle.unwrap();
        sender.try_send_to(&[1; 600], peer).unwrap();
        sender.try_send_to(&[2; 800], peer).unwrap();
        network.egress();
        assert_eq!(
            sender.try_send_to(&[3; 400], peer).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        assert_eq!(
            network
                .reactor
                .shared
                .borrow()
                .sockets
                .get::<udp::Socket>(handle)
                .send_queue(),
            872
        );
        let wakes = Arc::new(Wakes(AtomicUsize::new(0)));
        let waker = Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);
        let payload = [4; MAX_DATAGRAM_SIZE];
        let mut send = Box::pin(sender.send_to(&payload, peer));
        assert!(send.as_mut().poll(&mut cx).is_pending());
        network.egress();
        assert!(wakes.0.swap(0, Ordering::SeqCst) > 0);
        assert!(send.as_mut().poll(&mut cx).is_pending());
        assert_eq!(wakes.0.load(Ordering::SeqCst), 0);
        network.egress();
        assert_eq!(
            network
                .reactor
                .shared
                .borrow()
                .sockets
                .get::<udp::Socket>(handle)
                .send_queue(),
            0
        );
        assert!(wakes.0.swap(0, Ordering::SeqCst) > 0);
        for _ in 0..10 {
            network.egress();
        }
        assert_eq!(wakes.0.load(Ordering::SeqCst), 0);
        assert!(matches!(
            send.as_mut().poll(&mut cx),
            Poll::Ready(Ok(MAX_DATAGRAM_SIZE))
        ));
        drop(send);
        assert!(network.reactor.shared.borrow().udp_send_waiters.is_empty());
    }

    #[test]
    fn empty_datagrams_use_slots_and_cancelled_operations_do_not_consume_or_enqueue() {
        let mut network = Network::new();
        let mut sender = network.bind(8000);
        let mut receiver = network.bind(8001);
        let peer = receiver.local_addr().unwrap();
        let wakes = Arc::new(Wakes(AtomicUsize::new(0)));
        let waker = Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);
        let mut buffer = [0; MAX_DATAGRAM_SIZE];
        {
            let mut receive = Box::pin(receiver.recv_from(&mut buffer));
            assert!(receive.as_mut().poll(&mut cx).is_pending());
        }
        sender.try_send_to(&[], peer).unwrap();
        {
            let mut send = Box::pin(sender.send_to(b"cancelled", peer));
            assert!(send.as_mut().poll(&mut cx).is_pending());
        }
        network.tick();
        assert!(wakes.0.load(Ordering::SeqCst) >= 2);
        let (length, meta) = receiver.try_recv_from(&mut []).unwrap();
        assert_eq!(length, 0);
        assert_eq!(meta.endpoint.port, 8000);
        assert_eq!(meta.local_address, Some(IpAddress::Ipv4(LOCAL)));
        assert_eq!(
            receiver.try_recv_from(&mut buffer).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        let payload: Vec<_> = (0..MAX_DATAGRAM_SIZE).map(|offset| offset as u8).collect();
        sender.try_send_to(&payload, peer).unwrap();
        network.tick();
        let (length, _) = receiver.try_recv_from(&mut buffer).unwrap();
        assert_eq!(&buffer[..length], payload);
    }

    #[test]
    fn oversize_and_invalid_destinations_fail_immediately_without_queueing() {
        let network = Network::new();
        let mut socket = network.bind(8000);
        let mut small = UdpSocket::bind(
            &network.reactor,
            8001,
            UdpOptions {
                tx_bytes: 3,
                ..SMALL
            },
        )
        .unwrap();
        let peer = SocketAddrV4::new(LOCAL, 8002);
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(
            socket.poll_send_to(&mut cx, &[0; MAX_DATAGRAM_SIZE + 1], peer),
            Poll::Ready(Err(error)) if error.kind() == io::ErrorKind::InvalidInput
        ));
        assert!(matches!(
            small.poll_send_to(&mut cx, b"four", peer),
            Poll::Ready(Err(error)) if error.kind() == io::ErrorKind::InvalidInput
        ));
        for peer in [
            SocketAddrV4::new(LOCAL, 0),
            SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 8002),
            SocketAddrV4::new(Ipv4Addr::BROADCAST, 8002),
            SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 255), 8002),
            SocketAddrV4::new(Ipv4Addr::new(224, 0, 0, 1), 8002),
            SocketAddrV4::new(Ipv4Addr::LOCALHOST, 8002),
        ] {
            assert_eq!(
                socket.try_send_to(b"invalid", peer).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
        }
        socket.try_send_to(b"valid", peer).unwrap();
        small.try_send_to(b"yes", peer).unwrap();
    }

    #[test]
    fn receive_overflow_and_truncation_drop_only_datagrams_and_recover() {
        let mut network = Network::new();
        let mut sender = network.bind(8000);
        let mut receiver = network.bind(8001);
        let peer = receiver.local_addr().unwrap();
        sender.try_send_to(b"first", peer).unwrap();
        network.tick();
        sender.try_send_to(b"dropped", peer).unwrap();
        network.tick();
        let mut buffer = [0; 32];
        let (length, _) = receiver.try_recv_from(&mut buffer).unwrap();
        assert_eq!(&buffer[..length], b"first");
        assert_eq!(
            receiver.try_recv_from(&mut buffer).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        sender.try_send_to(b"truncated", peer).unwrap();
        network.tick();
        assert_eq!(
            receiver.try_recv_from(&mut [0]).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        sender.try_send_to(b"recovered", peer).unwrap();
        network.tick();
        let (length, _) = receiver.try_recv_from(&mut buffer).unwrap();
        assert_eq!(&buffer[..length], b"recovered");
        network.reactor.shared.borrow().check().unwrap();
    }

    #[test]
    fn binding_is_exclusive_protocol_specific_bounded_and_released_on_close_or_drop() {
        let network = Network::new();
        let _tcp =
            TcpListener::bind(&network.reactor, FIRST_EPHEMERAL, 1, TcpOptions::default()).unwrap();
        let mut first = network.bind(0);
        let second = network.bind(0);
        assert_eq!(first.local_addr().unwrap().port(), FIRST_EPHEMERAL);
        assert_eq!(second.local_addr().unwrap().port(), FIRST_EPHEMERAL + 1);
        assert!(matches!(
            UdpSocket::bind(&network.reactor, FIRST_EPHEMERAL, SMALL),
            Err(error) if error.kind() == io::ErrorKind::AddrInUse
        ));
        let peer = SocketAddrV4::new(LOCAL, 8000);
        first.try_send_to(b"queued", peer).unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        assert!(first.poll_send_to(&mut cx, b"pending", peer).is_pending());
        assert_eq!(network.reactor.shared.borrow().udp_send_waiters.len(), 1);
        first.close();
        assert!(network.reactor.shared.borrow().udp_send_waiters.is_empty());
        assert_eq!(
            first.try_recv_from(&mut [0]).unwrap_err().kind(),
            io::ErrorKind::NotConnected
        );
        let replacement = network.bind(FIRST_EPHEMERAL);
        drop(replacement);
        let mut sockets = vec![network.bind(FIRST_EPHEMERAL)];
        while network.reactor.socket_count() < MAX_SOCKETS {
            sockets.push(network.bind(0));
        }
        assert!(matches!(
            UdpSocket::bind(&network.reactor, 9000, SMALL),
            Err(error) if error.kind() == io::ErrorKind::OutOfMemory
        ));
        drop(sockets.pop());
        network.bind(9000);
    }

    #[test]
    fn server_binding_is_explicit_fixed_port_and_preserves_client_guards() {
        for multi_queue in [false, true] {
            let network = Network::new();
            network.reactor.shared.borrow_mut().udp_supported = !multi_queue;
            assert!(matches!(
                UdpSocket::bind_server(&network.reactor, 0, SMALL),
                Err(error) if error.kind() == io::ErrorKind::InvalidInput
            ));
            assert_eq!(network.reactor.socket_count(), 0);
            let server = UdpSocket::bind_server(&network.reactor, 8000, SMALL).unwrap();
            assert_eq!(server.local_addr().unwrap(), SocketAddrV4::new(LOCAL, 8000));
            assert!(matches!(
                UdpSocket::bind_server(&network.reactor, 8000, SMALL),
                Err(error) if error.kind() == io::ErrorKind::AddrInUse
            ));
            if multi_queue {
                for port in [0, 8001] {
                    assert!(matches!(
                        UdpSocket::bind(&network.reactor, port, SMALL),
                        Err(error) if error.kind() == io::ErrorKind::Unsupported
                    ));
                }
                assert_eq!(network.reactor.socket_count(), 1);
            }
            drop(server);
            assert_eq!(network.reactor.socket_count(), 0);
            UdpSocket::bind_server(&network.reactor, 8000, SMALL).unwrap();
        }
    }

    #[test]
    fn invalid_configuration_and_multiqueue_guard_leave_no_sockets() {
        let network = Network::new();
        for options in [
            UdpOptions {
                rx_packets: 0,
                ..SMALL
            },
            UdpOptions {
                tx_packets: usize::MAX,
                ..SMALL
            },
            UdpOptions {
                rx_bytes: 0,
                ..SMALL
            },
            UdpOptions {
                tx_bytes: usize::MAX,
                ..SMALL
            },
        ] {
            assert!(matches!(
                UdpSocket::bind(&network.reactor, 8000, options),
                Err(error) if error.kind() == io::ErrorKind::InvalidInput
            ));
            assert_eq!(network.reactor.socket_count(), 0);
        }
        {
            let mut shared = network.reactor.shared.borrow_mut();
            shared.udp_supported = false;
            shared.rss = Some(RssConfig::from_verified_parameters(vec![0; 16], vec![0]).unwrap());
        }
        assert!(matches!(
            UdpSocket::bind(&network.reactor, 0, SMALL),
            Err(error) if error.kind() == io::ErrorKind::Unsupported
        ));
        assert_eq!(network.reactor.socket_count(), 0);
        {
            let mut shared = network.reactor.shared.borrow_mut();
            shared.udp_supported = true;
            shared
                .interface
                .update_ip_addrs(|addresses| addresses.clear());
        }
        assert!(matches!(
            UdpSocket::bind(&network.reactor, 8000, SMALL),
            Err(error) if error.kind() == io::ErrorKind::AddrNotAvailable
        ));
        assert_eq!(network.reactor.socket_count(), 0);
    }

    #[test]
    fn failure_and_shutdown_wake_pending_send_receive_and_preserve_the_cause() {
        for shutdown in [false, true] {
            let network = Network::new();
            let mut sender = network.bind(8000);
            let mut receiver = network.bind(8001);
            let peer = receiver.local_addr().unwrap();
            sender.try_send_to(b"queued", peer).unwrap();
            let wakes = Arc::new(Wakes(AtomicUsize::new(0)));
            let waker = Waker::from(wakes.clone());
            let mut cx = Context::from_waker(&waker);
            let mut buffer = [0];
            let mut send = Box::pin(sender.send_to(b"pending", peer));
            let mut receive = Box::pin(receiver.recv_from(&mut buffer));
            assert!(send.as_mut().poll(&mut cx).is_pending());
            assert!(receive.as_mut().poll(&mut cx).is_pending());
            assert_eq!(network.reactor.shared.borrow().udp_send_waiters.len(), 1);
            if shutdown {
                network.reactor.shutdown();
            } else {
                network
                    .reactor
                    .shared
                    .borrow_mut()
                    .fail("injected UDP failure".into());
            }
            assert!(network.reactor.shared.borrow().udp_send_waiters.is_empty());
            assert_eq!(wakes.0.load(Ordering::SeqCst), 2);
            let cause = if shutdown {
                "shutdown"
            } else {
                "injected UDP failure"
            };
            assert!(matches!(
                send.as_mut().poll(&mut cx),
                Poll::Ready(Err(error)) if error.kind() == io::ErrorKind::BrokenPipe && error.to_string().contains(cause)
            ));
            assert!(matches!(
                receive.as_mut().poll(&mut cx),
                Poll::Ready(Err(error)) if error.kind() == io::ErrorKind::BrokenPipe && error.to_string().contains(cause)
            ));
            drop(send);
            drop(receive);
            drop(sender);
            drop(receiver);
            assert_eq!(network.reactor.socket_count(), 0);
        }
    }
}
