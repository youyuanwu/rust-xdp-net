//! Linux raw-socket peers and independent wire validation for isolated tests.
//! AF_PACKET helpers use the kernel packet path, not AF_XDP rings or UMEM.

use super::{CLIENT, SERVER};
use anyhow::{Context, Result, ensure};
use std::{
    collections::{HashMap, HashSet},
    ffi::CString,
    io,
    net::Ipv4Addr,
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

pub fn option<T>(socket: &impl AsRawFd, level: i32, name: i32, value: &T) -> io::Result<()> {
    // SAFETY: value points to an initialized option value valid for this synchronous syscall.
    let result = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            level,
            name,
            std::ptr::from_ref(value).cast(),
            std::mem::size_of::<T>()
                .try_into()
                .expect("socket option fits socklen_t"),
        )
    };
    if result < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// An owned Linux raw socket, closed on drop; network configuration is fixture-owned.
pub struct RawSocket(OwnedFd);

impl RawSocket {
    /// Open an Ethernet peer/capture socket on the standard client0 test interface.
    pub fn packet() -> Result<Self> {
        Self::packet_on("client0")
    }

    /// Bind an AF_PACKET socket to an interface in the calling thread's namespace.
    ///
    /// Sends and receives full Ethernet frames. This does not create links,
    /// install XDP, or select a queue; the fixture configures those separately.
    pub fn packet_on(interface: &str) -> Result<Self> {
        let socket = Self::new(libc::AF_PACKET, i32::from((libc::ETH_P_ALL as u16).to_be()))?;
        let name = CString::new(interface)?;
        // SAFETY: name is a NUL-terminated interface name.
        let index = unsafe { libc::if_nametoindex(name.as_ptr()) };
        ensure!(
            index > 0,
            "{interface} interface lookup failed: {}",
            io::Error::last_os_error()
        );
        let address = libc::sockaddr_ll {
            sll_family: libc::AF_PACKET as u16,
            sll_protocol: (libc::ETH_P_ALL as u16).to_be(),
            sll_ifindex: i32::try_from(index)?,
            sll_hatype: 0,
            sll_pkttype: 0,
            sll_halen: 0,
            sll_addr: [0; 8],
        };
        // SAFETY: address has sockaddr_ll layout and the supplied length matches it.
        let result = unsafe {
            libc::bind(
                socket.0.as_raw_fd(),
                std::ptr::from_ref(&address).cast(),
                std::mem::size_of_val(&address).try_into()?,
            )
        };
        ensure!(result == 0, "bind capture: {}", io::Error::last_os_error());
        Ok(socket)
    }

    /// Create an unbound raw socket with a 100 ms receive timeout.
    pub fn new(domain: i32, protocol: i32) -> Result<Self> {
        // SAFETY: this creates a new fd owned exclusively by the returned OwnedFd.
        let fd = unsafe { libc::socket(domain, libc::SOCK_RAW | libc::SOCK_CLOEXEC, protocol) };
        ensure!(fd >= 0, "create raw socket: {}", io::Error::last_os_error());
        // SAFETY: fd was successfully created and ownership has not been transferred.
        let socket = Self(unsafe { OwnedFd::from_raw_fd(fd) });
        option(
            &socket.0,
            libc::SOL_SOCKET,
            libc::SO_RCVTIMEO,
            &libc::timeval {
                tv_sec: 0,
                tv_usec: 100_000,
            },
        )?;
        Ok(socket)
    }

    /// Receive using the socket's timeout; timeout/error results remain visible.
    pub fn recv(&self, buffer: &mut [u8]) -> io::Result<usize> {
        self.recv_with_flags(buffer, 0)
    }

    /// Receive immediately, returning `WouldBlock` when no frame is available.
    /// Per-call flags leave the socket's configured receive timeout unchanged.
    pub fn recv_nonblocking(&self, buffer: &mut [u8]) -> io::Result<usize> {
        self.recv_with_flags(buffer, libc::MSG_DONTWAIT)
    }

    fn recv_with_flags(&self, buffer: &mut [u8], flags: i32) -> io::Result<usize> {
        // SAFETY: buffer is writable for its entire supplied length.
        let length = unsafe {
            libc::recv(
                self.0.as_raw_fd(),
                buffer.as_mut_ptr().cast(),
                buffer.len(),
                flags,
            )
        };
        if length < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(length as usize)
    }

    pub fn send(&self, packet: &[u8]) -> io::Result<()> {
        // SAFETY: packet is readable for the supplied length.
        let sent =
            unsafe { libc::send(self.0.as_raw_fd(), packet.as_ptr().cast(), packet.len(), 0) };
        if sent < 0 {
            return Err(io::Error::last_os_error());
        }
        if sent as usize != packet.len() {
            return Err(io::Error::other("short raw packet send"));
        }
        Ok(())
    }

    pub fn send_icmp(&self, packet: &[u8]) -> Result<()> {
        let address = libc::sockaddr_in {
            sin_family: libc::AF_INET as u16,
            sin_port: 0,
            sin_addr: libc::in_addr {
                s_addr: u32::from_ne_bytes(SERVER.octets()),
            },
            sin_zero: [0; 8],
        };
        // SAFETY: both slices/structs are initialized and valid throughout sendto.
        let sent = unsafe {
            libc::sendto(
                self.0.as_raw_fd(),
                packet.as_ptr().cast(),
                packet.len(),
                0,
                std::ptr::from_ref(&address).cast(),
                std::mem::size_of_val(&address).try_into()?,
            )
        };
        ensure!(
            sent >= 0 && sent as usize == packet.len(),
            "send ICMP: {}",
            io::Error::last_os_error()
        );
        Ok(())
    }

    fn drops(&self) -> Result<u32> {
        let mut stats = libc::tpacket_stats {
            tp_packets: 0,
            tp_drops: 0,
        };
        let mut length = std::mem::size_of_val(&stats).try_into()?;
        // SAFETY: stats and length are writable and match the packet statistics ABI.
        let result = unsafe {
            libc::getsockopt(
                self.0.as_raw_fd(),
                libc::SOL_PACKET,
                libc::PACKET_STATISTICS,
                std::ptr::from_mut(&mut stats).cast(),
                &mut length,
            )
        };
        ensure!(
            result == 0,
            "read capture drops: {}",
            io::Error::last_os_error()
        );
        ensure!(
            usize::try_from(length)? == std::mem::size_of_val(&stats),
            "unexpected capture statistics size"
        );
        Ok(stats.tp_drops)
    }
}

pub fn checksum(data: &[u8]) -> u16 {
    let mut sum = 0u32;
    for pair in data.chunks(2) {
        sum += u32::from(u16::from_be_bytes([pair[0], *pair.get(1).unwrap_or(&0)]));
    }
    while sum >> 16 != 0 {
        sum = (sum & 0xffff) + (sum >> 16);
    }
    !(sum as u16)
}

#[derive(Clone, Default)]
pub struct Stats {
    pub arp_requests: u64,
    pub arp_replies: u64,
    pub arp_targets: HashSet<Ipv4Addr>,
    pub arp_requests_by_target: HashMap<Ipv4Addr, u64>,
    pub tcp_packets: u64,
    pub tcp_fins: HashMap<u16, u64>,
    pub tcp_destinations: HashSet<(Ipv4Addr, [u8; 6])>,
    pub udp_packets: u64,
    pub udp_destinations: HashSet<(Ipv4Addr, [u8; 6])>,
    pub zero_windows: u64,
    pub repeated: HashMap<u16, u64>,
    seen: HashSet<(u16, u32, usize)>,
}

impl Stats {
    fn inspect(&mut self, frame: &[u8]) -> Result<()> {
        ensure!(
            (14..=1514).contains(&frame.len()),
            "invalid Ethernet size {}",
            frame.len()
        );
        if frame[12..14] == [8, 6] {
            ensure!(frame.len() >= 42, "truncated ARP");
            let operation = u16::from_be_bytes(frame[20..22].try_into()?);
            self.arp_requests += u64::from(operation == 1);
            self.arp_replies += u64::from(operation == 2);
            if operation == 1 {
                let target = Ipv4Addr::from(<[u8; 4]>::try_from(&frame[38..42])?);
                self.arp_targets.insert(target);
                *self.arp_requests_by_target.entry(target).or_default() += 1;
            }
            return Ok(());
        }
        if frame[12..14] != [8, 0] {
            return Ok(());
        }
        let packet = &frame[14..];
        ensure!(packet.len() >= 20, "truncated IPv4");
        let header = usize::from(packet[0] & 15) * 4;
        let length = usize::from(u16::from_be_bytes(packet[2..4].try_into()?));
        ensure!(
            20 <= header && header <= length && length <= packet.len(),
            "invalid IPv4 lengths"
        );
        ensure!(checksum(&packet[..header]) == 0, "invalid IPv4 checksum");
        if packet[9] == 17 {
            ensure!(
                u16::from_be_bytes(packet[6..8].try_into()?) & 0x3fff == 0,
                "unexpected fragmented UDP"
            );
            let udp = &packet[header..length];
            ensure!(udp.len() >= 8, "truncated UDP");
            ensure!(
                usize::from(u16::from_be_bytes(udp[4..6].try_into()?)) == udp.len(),
                "invalid UDP length"
            );
            ensure!(udp[6..8] != [0, 0], "missing UDP checksum");
            let mut pseudo = Vec::with_capacity(12 + udp.len());
            pseudo.extend_from_slice(&packet[12..20]);
            pseudo.extend_from_slice(&[0, 17]);
            pseudo.extend_from_slice(&u16::try_from(udp.len())?.to_be_bytes());
            pseudo.extend_from_slice(udp);
            ensure!(
                checksum(&pseudo) == 0,
                "invalid UDP checksum; check veth offloads"
            );
            self.udp_packets += 1;
            self.udp_destinations.insert((
                Ipv4Addr::from(<[u8; 4]>::try_from(&packet[16..20])?),
                frame[..6].try_into()?,
            ));
            return Ok(());
        }
        if packet[9] != 6 {
            return Ok(());
        }
        let tcp = &packet[header..length];
        ensure!(tcp.len() >= 20, "truncated TCP");
        let mut pseudo = Vec::with_capacity(12 + tcp.len());
        pseudo.extend_from_slice(&packet[12..20]);
        pseudo.extend_from_slice(&[0, 6]);
        pseudo.extend_from_slice(&u16::try_from(tcp.len())?.to_be_bytes());
        pseudo.extend_from_slice(tcp);
        ensure!(
            checksum(&pseudo) == 0,
            "invalid TCP checksum; check veth offloads"
        );
        let tcp_header = usize::from(tcp[12] >> 4) * 4;
        ensure!(
            20 <= tcp_header && tcp_header <= tcp.len(),
            "invalid TCP header"
        );
        self.tcp_packets += 1;
        self.tcp_destinations.insert((
            Ipv4Addr::from(<[u8; 4]>::try_from(&packet[16..20])?),
            frame[..6].try_into()?,
        ));
        if packet[12..16] == CLIENT.octets() && tcp[14..16] == [0, 0] {
            self.zero_windows += 1;
        }
        let length = tcp.len() - tcp_header;
        if packet[12..16] == SERVER.octets() && tcp[13] & 1 != 0 {
            let port = u16::from_be_bytes(tcp[2..4].try_into()?);
            *self.tcp_fins.entry(port).or_default() += 1;
        }
        if packet[12..16] == SERVER.octets() && length > 0 {
            let port = u16::from_be_bytes(tcp[2..4].try_into()?);
            let sequence = u32::from_be_bytes(tcp[4..8].try_into()?);
            if !self.seen.insert((port, sequence, length)) {
                *self.repeated.entry(port).or_default() += 1;
            }
        }
        Ok(())
    }
}

pub struct Capture {
    stop: Arc<AtomicBool>,
    stats: Arc<Mutex<Stats>>,
    thread: Option<JoinHandle<Result<()>>>,
}

impl Capture {
    pub fn start() -> Result<Self> {
        let socket = RawSocket::packet()?;
        // Bypass the host's lower rmem_max cap for the bounded eight-flow capture.
        option(
            &socket.0,
            libc::SOL_SOCKET,
            libc::SO_RCVBUFFORCE,
            &(16 * 1024 * 1024i32),
        )?;
        let mut capacity = 0i32;
        let mut length = std::mem::size_of_val(&capacity).try_into()?;
        // SAFETY: capacity and length match the integer SO_RCVBUF output ABI.
        let result = unsafe {
            libc::getsockopt(
                socket.0.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_RCVBUF,
                std::ptr::from_mut(&mut capacity).cast(),
                &mut length,
            )
        };
        ensure!(
            result == 0,
            "read capture buffer: {}",
            io::Error::last_os_error()
        );
        ensure!(
            capacity >= 32 * 1024 * 1024,
            "capture buffer was capped: {capacity}"
        );
        let stop = Arc::new(AtomicBool::new(false));
        let stats = Arc::new(Mutex::new(Stats::default()));
        let (stopped, observed) = (stop.clone(), stats.clone());
        let thread = thread::spawn(move || {
            let mut buffer = [0; 65536];
            let mut draining = None;
            loop {
                if stopped.load(Ordering::SeqCst) {
                    let started = draining.get_or_insert_with(Instant::now);
                    ensure!(
                        started.elapsed() < Duration::from_secs(2),
                        "capture drain deadline"
                    );
                }
                match socket.recv(&mut buffer) {
                    Ok(length) => observed
                        .lock()
                        .map_err(|_| anyhow::anyhow!("capture mutex poisoned"))?
                        .inspect(&buffer[..length])?,
                    Err(error)
                        if matches!(
                            error.kind(),
                            io::ErrorKind::WouldBlock
                                | io::ErrorKind::TimedOut
                                | io::ErrorKind::Interrupted
                        ) =>
                    {
                        if draining.is_some() && error.kind() != io::ErrorKind::Interrupted {
                            break;
                        }
                    }
                    Err(error) => return Err(error.into()),
                }
            }
            let drops = socket.drops()?;
            ensure!(
                drops == 0,
                "capture dropped {drops} packets; evidence is incomplete (processed {} TCP packets)",
                observed
                    .lock()
                    .map_err(|_| anyhow::anyhow!("capture mutex poisoned"))?
                    .tcp_packets
            );
            Ok(())
        });
        Ok(Self {
            stop,
            stats,
            thread: Some(thread),
        })
    }

    pub fn stats(&self) -> Result<Stats> {
        Ok(self
            .stats
            .lock()
            .map_err(|_| anyhow::anyhow!("capture mutex poisoned"))?
            .clone())
    }

    pub fn wait(&self, check: impl Fn(&Stats) -> bool) -> Result<()> {
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(5) {
            ensure!(
                !self
                    .thread
                    .as_ref()
                    .is_some_and(|thread| thread.is_finished()),
                "capture stopped before evidence arrived"
            );
            if check(&self.stats()?) {
                return Ok(());
            }
            thread::sleep(Duration::from_millis(5));
        }
        anyhow::bail!("missing packet capture evidence before deadline")
    }

    pub fn finish(&mut self) -> Result<()> {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            thread
                .join()
                .map_err(|panic| anyhow::anyhow!("capture panicked: {panic:?}"))?
                .context("packet capture validation")?;
        }
        Ok(())
    }
}

impl Drop for Capture {
    fn drop(&mut self) {
        if let Err(error) = self.finish() {
            eprintln!("{error:#}");
            if !thread::panicking() {
                panic!("packet capture failed");
            }
        }
    }
}
