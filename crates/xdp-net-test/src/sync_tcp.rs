use std::{
    sync::mpsc::TryRecvError,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use super::{Control, Event, Mode, Report};
use anyhow::{Context, Result, ensure};
use smoltcp::{
    iface::{Config, Interface, PollIngressSingleResult, SocketSet},
    socket::tcp::{self, State},
    time::{Duration as StackDuration, Instant as StackInstant},
    wire::{EthernetAddress, IpCidr, Ipv4Address},
};
use xdp_net::{POOL_SIZE, RING_SIZE, XdpDevice};

const LOCAL_IP: Ipv4Address = Ipv4Address::new(192, 0, 2, 2);
const PEER_IP: Ipv4Address = Ipv4Address::new(192, 0, 2, 1);
const BUFFER_SIZE: usize = 4096;
const CLIENT_BYTES: usize = 1024 * 1024;
const LISTENERS: usize = 16;

pub(super) fn run(mode: Mode, control: Option<Control>) -> Result<Report> {
    let mut device = XdpDevice::open("server0")?;
    let mut config = Config::new(EthernetAddress([2, 0, 0, 0, 0, 2]).into());
    config.random_seed = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64
        ^ u64::from(std::process::id());
    let mut interface = Interface::new(config, &mut device, StackInstant::from_millis(0));
    interface.update_ip_addrs(|addresses| {
        addresses
            .push(IpCidr::new(LOCAL_IP.into(), 24))
            .expect("one address fits the interface");
    });
    let mut sockets = SocketSet::new(vec![]);
    let started = Instant::now();
    let report = if mode == Mode::Serve {
        serve(
            &mut interface,
            &mut device,
            &mut sockets,
            started,
            control.context("synchronous server control missing")?,
        )?
    } else {
        ensure!(
            matches!(mode, Mode::Connect | Mode::Timeout),
            "unsupported synchronous TCP operation"
        );
        connect(
            &mut interface,
            &mut device,
            &mut sockets,
            started,
            mode == Mode::Timeout,
        )?;
        Report::default()
    };
    finish(&mut interface, &mut device, &mut sockets, started)?;
    Ok(report)
}

fn now(started: Instant) -> StackInstant {
    StackInstant::from_micros(started.elapsed().as_micros() as i64)
}

fn tick(
    interface: &mut Interface,
    device: &mut XdpDevice,
    sockets: &mut SocketSet<'_>,
    started: Instant,
) -> Result<()> {
    device.progress()?;
    let timestamp = now(started);
    interface.poll_maintenance(timestamp);
    for _ in 0..RING_SIZE {
        if interface.poll_ingress_single(timestamp, device, sockets)
            == PollIngressSingleResult::None
        {
            break;
        }
    }
    interface.poll_egress(timestamp, device, sockets);
    device.progress()?;
    thread::sleep(Duration::from_micros(100));
    Ok(())
}

fn socket() -> tcp::Socket<'static> {
    let mut socket = tcp::Socket::new(
        tcp::SocketBuffer::new(vec![0; BUFFER_SIZE]),
        tcp::SocketBuffer::new(vec![0; BUFFER_SIZE]),
    );
    socket.set_timeout(Some(StackDuration::from_secs(10)));
    socket.set_ack_delay(None);
    socket.set_nagle_enabled(false);
    socket
}

struct Echo {
    pending: [u8; BUFFER_SIZE],
    offset: usize,
    length: usize,
    active: bool,
    closing: bool,
}

impl Echo {
    fn new() -> Self {
        Self {
            pending: [0; BUFFER_SIZE],
            offset: 0,
            length: 0,
            active: false,
            closing: false,
        }
    }

    fn process(&mut self, socket: &mut tcp::Socket<'_>) -> Result<(usize, usize)> {
        let mut received = 0;
        let mut sent = 0;
        if self.offset == self.length && socket.can_recv() {
            self.offset = 0;
            self.length = socket.recv_slice(&mut self.pending)?;
            received = self.length;
        }
        if self.offset < self.length && socket.can_send() {
            sent = socket.send_slice(&self.pending[self.offset..self.length])?;
            self.offset += sent;
        }
        if !socket.may_recv() && self.offset == self.length && socket.may_send() && !self.closing {
            socket.close();
            self.closing = true;
        }
        Ok((received, sent))
    }
}

fn serve(
    interface: &mut Interface,
    device: &mut XdpDevice,
    sockets: &mut SocketSet<'_>,
    started: Instant,
    control: Control,
) -> Result<Report> {
    let mut stopping = None;
    let mut connections = Vec::with_capacity(LISTENERS);
    for _ in 0..LISTENERS {
        let mut listener = socket();
        listener.listen((LOCAL_IP, 8000))?;
        connections.push((sockets.add(listener), Echo::new()));
    }
    control
        .events
        .send(Event::Ready)
        .context("readiness receiver closed")?;
    let (mut accepted, mut closed, mut resets, mut received, mut sent) = (0, 0, 0, 0, 0);
    loop {
        match control.stop.try_recv() {
            Ok(()) => stopping = Some(Instant::now()),
            Err(TryRecvError::Disconnected) if stopping.is_none() => {
                stopping = Some(Instant::now())
            }
            Err(TryRecvError::Empty | TryRecvError::Disconnected) => {}
        }
        if stopping.is_some() && accepted == closed {
            break;
        }
        if let Some(requested) = stopping {
            ensure!(
                requested.elapsed() < Duration::from_secs(2),
                "server shutdown left active connections: accepted={accepted}, closed={closed}"
            );
        }
        ensure!(
            started.elapsed() < Duration::from_secs(60),
            "server deadline: accepted={accepted}, closed={closed}"
        );
        tick(interface, device, sockets, started)?;
        for (handle, echo) in &mut connections {
            let socket = sockets.get_mut::<tcp::Socket>(*handle);
            if !echo.active && matches!(socket.state(), State::Established | State::CloseWait) {
                echo.active = true;
                accepted += 1;
            }
            if echo.active && !socket.is_active() {
                closed += 1;
                if !echo.closing {
                    resets += 1;
                }
                *echo = Echo::new();
            }
            if !socket.is_open() && stopping.is_none() {
                socket.listen((LOCAL_IP, 8000))?;
            }
            if echo.active {
                let (read, written) = echo.process(socket)?;
                received += read;
                sent += written;
            }
        }
    }
    println!(
        "PASS: TCP server accepted={accepted}, closed={closed}, resets={resets}, \
         received={received}, echoed={sent}"
    );
    Ok(Report {
        accepted,
        closed,
        resets,
    })
}

fn connect(
    interface: &mut Interface,
    device: &mut XdpDevice,
    sockets: &mut SocketSet<'_>,
    started: Instant,
    expect_timeout: bool,
) -> Result<()> {
    let mut client = socket();
    if expect_timeout {
        client.set_timeout(Some(StackDuration::from_secs(2)));
    }
    client.connect(
        interface.context(),
        (PEER_IP, if expect_timeout { 8002 } else { 8001 }),
        (LOCAL_IP, 49152),
    )?;
    let handle = sockets.add(client);
    let (mut sent, mut received, mut established, mut closing) = (0, 0, false, false);
    let mut buffer = [0; BUFFER_SIZE];
    loop {
        ensure!(
            started.elapsed() < Duration::from_secs(15),
            "client deadline: connected={established}, sent={sent}, received={received}"
        );
        tick(interface, device, sockets, started)?;
        let socket = sockets.get_mut::<tcp::Socket>(handle);
        established |= socket.state() == State::Established;
        if !socket.is_open() {
            if expect_timeout {
                ensure!(
                    !established && started.elapsed() >= Duration::from_secs(2),
                    "connection closed without exercising the two-second TCP timeout"
                );
                println!(
                    "PASS: TCP connection timed out without TCP replies ({:?})",
                    started.elapsed()
                );
            } else {
                ensure!(
                    established && sent == CLIENT_BYTES && received == CLIENT_BYTES && closing,
                    "connection closed before complete echo: sent={sent}, received={received}"
                );
                println!("PASS: active TCP open and exact {received}-byte echo");
            }
            return Ok(());
        }
        if !expect_timeout && socket.can_send() && sent < CLIENT_BYTES {
            let length = BUFFER_SIZE.min(CLIENT_BYTES - sent);
            for (index, byte) in buffer[..length].iter_mut().enumerate() {
                *byte = pattern(sent + index);
            }
            sent += socket.send_slice(&buffer[..length])?;
        }
        if socket.can_recv() {
            let length = socket.recv_slice(&mut buffer)?;
            ensure!(!expect_timeout, "unexpected data during timeout test");
            ensure!(
                received + length <= CLIENT_BYTES,
                "peer echoed excess bytes"
            );
            for (index, byte) in buffer[..length].iter().enumerate() {
                ensure!(
                    *byte == pattern(received + index),
                    "echo corruption at byte {}",
                    received + index
                );
            }
            received += length;
        }
        if !expect_timeout && received == CLIENT_BYTES && sent == CLIENT_BYTES && !closing {
            socket.close();
            closing = true;
        }
    }
}

fn pattern(offset: usize) -> u8 {
    (offset as u8).wrapping_mul(31) ^ 0xa5
}

fn finish(
    interface: &mut Interface,
    device: &mut XdpDevice,
    sockets: &mut SocketSet<'_>,
    started: Instant,
) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        tick(interface, device, sockets, started)?;
        let counts = device.packet_socket().frame_counts();
        if counts.tx_free == POOL_SIZE && counts.rx_ready == 0 {
            ensure!(
                counts.rx_kernel + counts.rx_refill == POOL_SIZE && counts.tx_reserved == 0,
                "incomplete frame recovery: {counts:?}"
            );
            let counters = device.packet_socket().counters();
            ensure!(
                counters.tx_queued == counters.tx_completed,
                "incomplete TX reclamation: {counters:?}"
            );
            let stats = device.packet_socket().kernel_statistics()?;
            ensure!(
                stats.rx_invalid_descs() == 0 && stats.tx_invalid_descs() == 0,
                "invalid descriptors: {stats:?}"
            );
            println!("Packet accounting: {counts:?}; kernel={stats:?}");
            return Ok(());
        }
        ensure!(
            Instant::now() < deadline,
            "packet shutdown timeout: {counts:?}"
        );
    }
}
