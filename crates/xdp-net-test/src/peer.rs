use super::{
    MIB, SERVER,
    capture::{self, Capture, RawSocket},
    command,
};
use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::{
    io::{Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

pub fn connect() -> Result<TcpStream> {
    let stream = TcpStream::connect_timeout(&(SERVER, 8000).into(), Duration::from_secs(5))?;
    stream.set_read_timeout(Some(Duration::from_secs(8)))?;
    stream.set_write_timeout(Some(Duration::from_secs(8)))?;
    Ok(stream)
}

pub fn transfer(payload: &[u8], chunk: usize, pause: bool) -> Result<()> {
    let mut stream = connect()?;
    if pause {
        capture::option(&stream, libc::SOL_SOCKET, libc::SO_RCVBUF, &4096i32)?;
    }
    let mut sender = stream.try_clone()?;
    thread::scope(|scope| {
        let sending = scope.spawn(move || -> Result<()> {
            for bytes in payload.chunks(chunk) {
                sender.write_all(bytes)?;
            }
            sender.shutdown(Shutdown::Write)?;
            Ok(())
        });
        let receiving = (|| -> Result<()> {
            if pause {
                thread::sleep(Duration::from_millis(250));
            }
            let started = Instant::now();
            let mut buffer = [0; 8192];
            let mut offset = 0;
            while offset < payload.len() {
                ensure!(
                    started.elapsed() < Duration::from_secs(20),
                    "TCP transfer deadline"
                );
                let length = stream.read(&mut buffer)?;
                ensure!(
                    length > 0 && length <= payload.len() - offset,
                    "incomplete/excess echo"
                );
                ensure!(
                    buffer[..length] == payload[offset..offset + length],
                    "echo corruption at {offset}"
                );
                offset += length;
            }
            ensure!(
                stream.read(&mut buffer[..1])? == 0,
                "excess echo data after payload"
            );
            Ok(())
        })();
        let shutdown = stream.shutdown(Shutdown::Both);
        let sent = sending
            .join()
            .map_err(|panic| anyhow::anyhow!("sender panicked: {panic:?}"))?;
        receiving?;
        sent?;
        if let Err(error) = shutdown {
            ensure!(
                error.kind() == std::io::ErrorKind::NotConnected,
                "TCP shutdown failed: {error}"
            );
        }
        Ok(())
    })
}

pub fn ping() -> Result<()> {
    let socket = RawSocket::new(libc::AF_INET, libc::IPPROTO_ICMP)?;
    let identifier = (std::process::id() as u16).to_be_bytes();
    let mut packet = vec![8, 0, 0, 0, identifier[0], identifier[1], 0, 1];
    packet.extend_from_slice(b"rust-xdp-icmp");
    let sum = capture::checksum(&packet);
    packet[2..4].copy_from_slice(&sum.to_be_bytes());
    socket.send_icmp(&packet)?;
    let mut buffer = [0; 2048];
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        match socket.recv(&mut buffer) {
            Ok(length) => {
                ensure!(length >= 20, "truncated ICMP packet");
                let header = usize::from(buffer[0] & 15) * 4;
                ensure!(
                    header >= 20 && header + 8 <= length,
                    "invalid ICMP reply length"
                );
                let reply = &buffer[header..length];
                if buffer[12..16] == SERVER.octets() && reply[..2] == [0, 0] {
                    ensure!(
                        capture::checksum(reply) == 0 && reply[4..] == packet[4..],
                        "incorrect ICMP echo"
                    );
                    return Ok(());
                }
            }
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(error) => return Err(error.into()),
        }
    }
    anyhow::bail!("no userspace ICMP reply")
}

pub struct Impairment(bool);

impl Impairment {
    pub fn new(kind: &str) -> Result<Self> {
        let mut impairment = Self(false);
        if kind == "delay" {
            command(
                "tc",
                &[
                    "qdisc", "replace", "dev", "client0", "root", "handle", "30:", "netem",
                    "delay", "40ms",
                ],
            )?;
            impairment.0 = true;
        } else {
            command(
                "tc",
                &[
                    "qdisc", "replace", "dev", "client0", "root", "handle", "1:", "prio", "bands",
                    "3",
                ],
            )?;
            impairment.0 = true;
            command(
                "tc",
                &[
                    "qdisc", "add", "dev", "client0", "parent", "1:3", "handle", "30:", "netem",
                    "loss", "100%",
                ],
            )?;
            let mut args = vec![
                "filter", "add", "dev", "client0", "parent", "1:", "protocol", "ip", "prio", "1",
                "u32", "match", "ip", "protocol", "6", "0xff",
            ];
            if kind == "acks" {
                args.extend(["match", "u8", "0x10", "0xff", "at", "33"]);
            }
            args.extend(["flowid", "1:3"]);
            command("tc", &args)?;
        }
        Ok(impairment)
    }

    pub fn stats(&self) -> Result<(u64, u64)> {
        let rows: Vec<Value> = serde_json::from_str(&command(
            "tc",
            &["-s", "-j", "qdisc", "show", "dev", "client0"],
        )?)?;
        let stats = rows
            .iter()
            .find(|row| row["kind"] == "netem")
            .context("netem qdisc missing")?;
        Ok((
            stats["packets"]
                .as_u64()
                .context("missing netem packet count")?,
            stats["drops"]
                .as_u64()
                .context("missing netem drop count")?,
        ))
    }

    pub fn finish(&mut self) -> Result<()> {
        if self.0 {
            command("tc", &["qdisc", "del", "dev", "client0", "root"])?;
            self.0 = false;
        }
        Ok(())
    }
}

impl Drop for Impairment {
    fn drop(&mut self) {
        if let Err(error) = self.finish() {
            eprintln!("impairment cleanup failed: {error:#}");
            if !thread::panicking() {
                panic!("impairment cleanup failed");
            }
        }
    }
}

pub fn ack_loss(capture: &Capture) -> Result<()> {
    let mut peer = connect()?;
    let port = peer.local_addr()?.port();
    thread::sleep(Duration::from_millis(50));
    let before = capture.stats()?.repeated.get(&port).copied().unwrap_or(0);
    let mut impairment = Impairment::new("acks")?;
    let packet = b"verify-smoltcp-retransmission".repeat(16);
    peer.write_all(&packet)?;
    let mut reply = vec![0; packet.len()];
    peer.read_exact(&mut reply)?;
    ensure!(reply == packet, "ACK-loss echo corruption");
    capture.wait(|stats| stats.repeated.get(&port).copied().unwrap_or(0) > before)?;
    ensure!(
        impairment.stats()?.1 > 0,
        "ACK impairment dropped no packets"
    );
    impairment.finish()?;
    peer.shutdown(Shutdown::Write)?;
    ensure!(
        peer.read(&mut [0])? == 0,
        "duplicate bytes delivered after retransmission"
    );
    Ok(())
}

pub fn serve_linux(listener: TcpListener, defer_echo: bool) -> Result<()> {
    listener.set_nonblocking(true)?;
    let started = Instant::now();
    let (mut peer, _) = loop {
        match listener.accept() {
            Ok(peer) => break peer,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                ensure!(
                    started.elapsed() < Duration::from_secs(10),
                    "Linux accept timeout"
                );
                thread::sleep(Duration::from_millis(5));
            }
            Err(error) => return Err(error.into()),
        }
    };
    peer.set_nonblocking(false)?;
    peer.set_read_timeout(Some(Duration::from_secs(8)))?;
    peer.set_write_timeout(Some(Duration::from_secs(8)))?;
    let mut buffer = [0; 8192];
    let mut offset = 0;
    let mut pending = Vec::new();
    loop {
        let length = peer.read(&mut buffer)?;
        if length == 0 {
            break;
        }
        ensure!(offset + length <= MIB, "active client sent excess data");
        for (index, byte) in buffer[..length].iter().enumerate() {
            ensure!(
                *byte == ((offset + index) as u8).wrapping_mul(31) ^ 0xa5,
                "active-open corruption at {}",
                offset + index
            );
        }
        offset += length;
        if defer_echo {
            pending.extend_from_slice(&buffer[..length]);
        } else {
            peer.write_all(&buffer[..length])?;
        }
    }
    ensure!(offset == MIB, "active client sent {offset}/{MIB} bytes");
    if defer_echo {
        peer.write_all(&pending)?;
    }
    peer.shutdown(Shutdown::Write)?;
    Ok(())
}

pub fn flood() -> Result<()> {
    let stop = Arc::new(AtomicBool::new(false));
    let count = Arc::new(AtomicUsize::new(0));
    let (stopped, sent) = (stop.clone(), count.clone());
    let flood = thread::spawn(move || -> Result<()> {
        let socket = RawSocket::packet()?;
        let mut packet = [0; 60];
        packet[..14].copy_from_slice(&[2, 0, 0, 0, 0, 2, 2, 0, 0, 0, 0, 1, 0x88, 0xb6]);
        while !stopped.load(Ordering::SeqCst) {
            for _ in 0..32 {
                socket.send(&packet)?;
                sent.fetch_add(1, Ordering::SeqCst);
            }
            thread::sleep(Duration::from_millis(1));
        }
        Ok(())
    });
    let result = (|| -> Result<()> {
        for _ in 0..8 {
            transfer(&vec![42; 65536], 4096, false)?;
        }
        thread::sleep(Duration::from_millis(50));
        Ok(())
    })();
    stop.store(true, Ordering::SeqCst);
    let flooded = flood
        .join()
        .map_err(|panic| anyhow::anyhow!("flood sender panicked: {panic:?}"))?;
    result?;
    flooded?;
    ensure!(
        count.load(Ordering::SeqCst) >= 256,
        "insufficient flood traffic"
    );
    Ok(())
}
