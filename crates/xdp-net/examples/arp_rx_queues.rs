//! Observe ingress ARP queue metadata without attaching XDP or changing steering.

use std::{
    ffi::CString,
    io,
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};

#[derive(Clone, Copy, Debug)]
enum Bucket {
    Unrecorded,
    Queue(u16),
    Unexpected,
}

struct Observer {
    socket: OwnedFd,
    interface: String,
    bucket: Bucket,
    counts: [u64; 3],
}

fn option<T>(socket: &OwnedFd, name: i32, value: &T) -> Result<()> {
    // SAFETY: value is initialized and readable for the supplied option length.
    let result = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            name,
            std::ptr::from_ref(value).cast(),
            std::mem::size_of::<T>().try_into()?,
        )
    };
    ensure!(
        result == 0,
        "socket option {name}: {}",
        io::Error::last_os_error()
    );
    Ok(())
}

impl Observer {
    fn new(interface: &str, index: i32, bucket: Bucket, queues: u16) -> Result<Self> {
        // SAFETY: protocol zero disables reception until the filtered socket is bound.
        let fd = unsafe {
            libc::socket(
                libc::AF_PACKET,
                libc::SOCK_RAW | libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
                0,
            )
        };
        ensure!(
            fd >= 0,
            "create ARP observer: {}",
            io::Error::last_os_error()
        );
        // SAFETY: fd was created above and has no other owner.
        let socket = unsafe { OwnedFd::from_raw_fd(fd) };
        let instruction = |code: u32, jt, jf, k| libc::sock_filter {
            code: code as u16,
            jt,
            jf,
            k,
        };
        // SKF_AD_QUEUE reads skb.queue_mapping: RX uses queue+1; zero is unrecorded.
        let (comparison, value) = match bucket {
            Bucket::Unrecorded => (libc::BPF_JEQ, 0),
            Bucket::Queue(queue) => (libc::BPF_JEQ, u32::from(queue) + 1),
            Bucket::Unexpected => (libc::BPF_JGE, u32::from(queues) + 1),
        };
        let mut filter = [
            instruction(
                libc::BPF_LD | libc::BPF_W | libc::BPF_ABS,
                0,
                0,
                (libc::SKF_AD_OFF + libc::SKF_AD_PKTTYPE) as u32,
            ),
            instruction(
                libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K,
                3,
                0,
                u32::from(libc::PACKET_OUTGOING),
            ),
            instruction(
                libc::BPF_LD | libc::BPF_W | libc::BPF_ABS,
                0,
                0,
                (libc::SKF_AD_OFF + libc::SKF_AD_QUEUE) as u32,
            ),
            instruction(libc::BPF_JMP | comparison | libc::BPF_K, 0, 1, value),
            instruction(libc::BPF_RET | libc::BPF_K, 0, 0, 42),
            instruction(libc::BPF_RET | libc::BPF_K, 0, 0, 0),
        ];
        option(
            &socket,
            libc::SO_ATTACH_FILTER,
            &libc::sock_fprog {
                len: filter.len().try_into()?,
                filter: filter.as_mut_ptr(),
            },
        )?;
        let address = libc::sockaddr_ll {
            sll_family: libc::AF_PACKET as u16,
            sll_protocol: (libc::ETH_P_ARP as u16).to_be(),
            sll_ifindex: index,
            sll_hatype: 0,
            sll_pkttype: 0,
            sll_halen: 0,
            sll_addr: [0; 8],
        };
        // SAFETY: address has sockaddr_ll layout and the supplied length matches.
        let result = unsafe {
            libc::bind(
                socket.as_raw_fd(),
                std::ptr::from_ref(&address).cast(),
                std::mem::size_of_val(&address).try_into()?,
            )
        };
        ensure!(
            result == 0,
            "bind {interface}: {}",
            io::Error::last_os_error()
        );
        Ok(Self {
            socket,
            interface: interface.into(),
            bucket,
            counts: [0; 3],
        })
    }

    fn receive(&mut self) -> Result<()> {
        for _ in 0..64 {
            let mut frame = [0; 42];
            // SAFETY: frame is writable for its entire supplied length.
            let length = unsafe {
                libc::recv(
                    self.socket.as_raw_fd(),
                    frame.as_mut_ptr().cast(),
                    frame.len(),
                    0,
                )
            };
            if length < 0 {
                let error = io::Error::last_os_error();
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) {
                    return Ok(());
                }
                return Err(error).context("receive ARP observation");
            }
            ensure!(
                length == 42 && frame[12..14] == [8, 6],
                "truncated/non-ARP observation"
            );
            let counter = match u16::from_be_bytes([frame[20], frame[21]]) {
                1 => 0,
                2 => 1,
                _ => 2,
            };
            self.counts[counter] += 1;
        }
        Ok(())
    }

    fn report(&self) -> Result<u64> {
        let mut stats = libc::tpacket_stats {
            tp_packets: 0,
            tp_drops: 0,
        };
        let mut length = std::mem::size_of_val(&stats).try_into()?;
        // SAFETY: stats and length are writable and match the packet statistics ABI.
        let result = unsafe {
            libc::getsockopt(
                self.socket.as_raw_fd(),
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
        println!(
            "{} {:?}: requests={} replies={} other={} drops={}",
            self.interface,
            self.bucket,
            self.counts[0],
            self.counts[1],
            self.counts[2],
            stats.tp_drops
        );
        ensure!(
            stats.tp_drops == 0,
            "{}: observation lost packets",
            self.interface
        );
        let total = self.counts.iter().sum();
        ensure!(
            !matches!(self.bucket, Bucket::Unexpected) || total == 0,
            "{}: observed queue metadata outside the interface's RX queue range",
            self.interface
        );
        Ok(total)
    }
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let seconds: u64 = args
        .next()
        .context("usage: arp_rx_queues <seconds:1..60> <interface> [interface...]")?
        .parse()?;
    ensure!(
        (1..=60).contains(&seconds),
        "duration must be 1..=60 seconds"
    );
    let interfaces: Vec<_> = args.collect();
    ensure!(!interfaces.is_empty(), "at least one interface is required");
    let mut observers = Vec::new();
    for (position, interface) in interfaces.iter().enumerate() {
        ensure!(
            !interfaces[..position].contains(interface),
            "duplicate interface {interface}"
        );
        let name = CString::new(interface.as_str())?;
        // SAFETY: name is a NUL-terminated interface name.
        let index = unsafe { libc::if_nametoindex(name.as_ptr()) };
        ensure!(index > 0, "{interface}: {}", io::Error::last_os_error());
        let mut queues = Vec::new();
        for entry in std::fs::read_dir(format!("/sys/class/net/{interface}/queues"))? {
            let entry = entry?;
            if let Some(queue) = entry.file_name().to_string_lossy().strip_prefix("rx-") {
                queues.push(queue.parse::<u16>()?);
            }
        }
        queues.sort_unstable();
        let count = u16::try_from(queues.len())?;
        ensure!(
            count > 0 && count <= 256,
            "{interface}: observer supports 1..=256 RX queues"
        );
        ensure!(
            queues.iter().copied().eq(0..count),
            "{interface}: nonconsecutive RX queue IDs"
        );
        for bucket in std::iter::once(Bucket::Unrecorded)
            .chain(queues.into_iter().map(Bucket::Queue))
            .chain(std::iter::once(Bucket::Unexpected))
        {
            observers.push(Observer::new(interface, index.try_into()?, bucket, count)?);
        }
    }
    let mut polling: Vec<_> = observers
        .iter()
        .map(|observer| libc::pollfd {
            fd: observer.socket.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        })
        .collect();
    println!(
        "READY: observing ingress ARP for {seconds}s; no XDP attachment, steering changes, or transmissions"
    );
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(seconds) {
        // SAFETY: polling contains initialized pollfd entries for its supplied length.
        let result = unsafe { libc::poll(polling.as_mut_ptr(), polling.len().try_into()?, 100) };
        if result < 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error).context("poll ARP observers");
        }
        for (observer, event) in observers.iter_mut().zip(&polling) {
            ensure!(
                event.revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL) == 0,
                "{}: observer poll error {}",
                observer.interface,
                event.revents
            );
            if event.revents & libc::POLLIN != 0 {
                observer.receive()?;
            }
        }
    }
    let (mut total, mut recorded) = (0, 0);
    for observer in &observers {
        let count = observer.report()?;
        total += count;
        if matches!(observer.bucket, Bucket::Queue(_)) {
            recorded += count;
        }
    }
    ensure!(
        total > 0,
        "no inbound ARP observed; queue placement is unknown"
    );
    ensure!(
        recorded > 0,
        "ARP observed, but no RX queue was recorded; unrecorded is not queue zero"
    );
    println!(
        "Observed {total} interface-level ARP receptions, {recorded} with recorded RX queues."
    );
    println!(
        "This sample is not a steering guarantee or proof for packets redirected before the skb path."
    );
    Ok(())
}
