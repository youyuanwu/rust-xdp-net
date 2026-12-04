use std::{
    cell::Cell,
    io,
    net::{Ipv4Addr, SocketAddrV4},
    rc::Rc,
    sync::mpsc::TryRecvError,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use super::{Control, Event, Mode, Report};
use anyhow::{Context, Result, ensure};
use futures_util::io::{AsyncReadExt, AsyncWriteExt};
use smoltcp::{
    iface::{Config, Interface},
    time::Instant as StackInstant,
    wire::{EthernetAddress, IpCidr, Ipv4Address},
};
use tokio::{
    task::{JoinSet, LocalSet},
    time::timeout,
};
use xdp_net::{
    POOL_SIZE, XdpDevice,
    runtime::{Reactor, ReactorHandle},
    tcp::{TcpListener, TcpOptions, TcpStream},
};

const MIB: usize = 1024 * 1024;
const OPTIONS: TcpOptions = TcpOptions {
    buffer_size: 4096,
    timeout: Some(Duration::from_secs(10)),
};

pub(super) fn run(mode: Mode, control: Option<Control>) -> Result<Report> {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?
        .block_on(LocalSet::new().run_until(run_local(mode, control)))
}

async fn run_local(mode: Mode, control: Option<Control>) -> Result<Report> {
    let mut device = XdpDevice::open("server0")?;
    let mut config = Config::new(EthernetAddress([2, 0, 0, 0, 0, 2]).into());
    config.random_seed = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64;
    let mut interface = Interface::new(config, &mut device, StackInstant::from_millis(0));
    interface.update_ip_addrs(|addresses| {
        addresses
            .push(IpCidr::new(Ipv4Address::new(192, 0, 2, 2).into(), 24))
            .expect("one IP fits");
    });
    let reactor = Reactor::new(device, interface);
    let handle = reactor.handle();
    let mut worker = tokio::task::spawn_local(reactor.run());
    let heartbeat = Rc::new(Cell::new(0u64));
    let max_gap = Rc::new(Cell::new(Duration::ZERO));
    let ticks = heartbeat.clone();
    let gaps = max_gap.clone();
    let monitor = tokio::task::spawn_local(async move {
        let mut last = Instant::now();
        loop {
            tokio::time::sleep(Duration::from_millis(1)).await;
            let now = Instant::now();
            gaps.set(gaps.get().max(now - last));
            ticks.set(ticks.get() + 1);
            last = now;
        }
    });
    let report = tokio::select! {
        biased;
        result = timeout(Duration::from_secs(60), application(&handle, mode, control)) => {
            result.context("async application deadline")??
        }
        result = &mut worker => {
            result.context("reactor task panicked")??;
            anyhow::bail!("reactor stopped before the application");
        }
    };
    if mode != Mode::Shutdown {
        timeout(Duration::from_secs(3), async {
            while handle.socket_count() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .context("TCP sockets accumulated or failed to close")?;
        handle.shutdown();
    }
    let device = timeout(Duration::from_secs(3), worker)
        .await
        .context("reactor shutdown deadline")???;
    monitor.abort();
    let Err(error) = monitor.await;
    ensure!(error.is_cancelled(), "heartbeat task failed: {error}");
    ensure!(
        heartbeat.get() > 0,
        "unrelated Tokio timer made no progress"
    );
    ensure!(
        max_gap.get() < Duration::from_millis(500),
        "Tokio timer starved: {:?}",
        max_gap.get()
    );
    ensure!(
        handle.socket_count() == 0,
        "async sockets were not reclaimed"
    );
    let socket = device.packet_socket();
    let counts = socket.frame_counts();
    ensure!(
        counts.tx_free == POOL_SIZE
            && counts.tx_reserved == 0
            && counts.tx_pending == 0
            && counts.tx_in_flight == 0
            && counts.rx_refill + counts.rx_kernel == POOL_SIZE,
        "incomplete packet recovery: {counts:?}"
    );
    let counters = socket.counters();
    ensure!(
        counters.tx_queued == counters.tx_completed,
        "incomplete TX reclamation: {counters:?}"
    );
    let kernel = socket.kernel_statistics()?;
    ensure!(
        kernel.rx_invalid_descs() == 0 && kernel.tx_invalid_descs() == 0,
        "invalid descriptors: {kernel:?}"
    );
    println!("Packet accounting: {counts:?}; kernel={kernel:?}");
    println!(
        "PASS: async scheduling ticks={}, max_gap={:?}, sockets={}",
        heartbeat.get(),
        max_gap.get(),
        handle.socket_count()
    );
    Ok(report)
}

async fn application(
    handle: &ReactorHandle,
    mode: Mode,
    control: Option<Control>,
) -> Result<Report> {
    if matches!(mode, Mode::Serve | Mode::Http) {
        return serve(
            handle,
            control.context("async server control missing")?,
            mode,
        )
        .await;
    }
    match mode {
        Mode::Connect => connect(handle).await,
        Mode::Timeout => connect_timeout(handle).await,
        Mode::Cancel => cancel_connects(handle).await,
        Mode::ReadCancel => {
            cancel_read(
                handle,
                control.context("read cancellation control missing")?,
            )
            .await
        }
        Mode::Shutdown => shutdown_pending(handle).await,
        Mode::Serve | Mode::Http => unreachable!("serve handled above"),
    }?;
    Ok(Report::default())
}

fn peer(port: u16) -> SocketAddrV4 {
    SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), port)
}

async fn serve(handle: &ReactorHandle, control: Control, mode: Mode) -> Result<Report> {
    let mut listener = TcpListener::bind(handle, 8000, 16, OPTIONS)?;
    ensure!(
        timeout(Duration::from_millis(5), listener.accept())
            .await
            .is_err(),
        "accept completed without a peer"
    );
    let stopped = async {
        loop {
            match control.stop.try_recv() {
                Ok(()) | Err(TryRecvError::Disconnected) => return,
                Err(TryRecvError::Empty) => tokio::time::sleep(Duration::from_millis(1)).await,
            }
        }
    };
    let mut stopped = std::pin::pin!(stopped);
    let mut tasks = JoinSet::new();
    let (mut accepted, mut closed, mut resets, mut received) = (0, 0, 0, 0);
    control
        .events
        .send(Event::Ready)
        .context("readiness receiver closed")?;
    loop {
        tokio::select! {
            () = &mut stopped => {
                break;
            }
            result = listener.accept() => {
                let stream = result?;
                accepted += 1;
                tasks.spawn_local(async move {
                    if mode == Mode::Http {
                        super::http::connection(stream).await.map(|bytes| (bytes, false))
                    } else {
                        echo(stream).await
                    }
                });
            }
            result = tasks.join_next(), if !tasks.is_empty() => {
                let (bytes, reset) = result.context("connection task missing")?.context("connection task panicked")??;
                received += bytes;
                resets += usize::from(reset);
                closed += 1;
            }
        }
    }
    drop(listener);
    while let Some(result) = tasks.join_next().await {
        let (bytes, reset) = result.context("connection task panicked")??;
        received += bytes;
        resets += usize::from(reset);
        closed += 1;
    }
    ensure!(accepted == closed, "connection tasks leaked");
    println!(
        "PASS: TCP server accepted={accepted}, closed={closed}, resets={resets}, received={received}, echoed={received}"
    );
    Ok(Report {
        accepted,
        closed,
        resets,
    })
}

async fn echo(mut stream: TcpStream) -> Result<(usize, bool)> {
    let mut bytes = 0;
    let mut buffer = [0; 8192];
    let result = async {
        loop {
            let length = stream.read(&mut buffer).await?;
            if length == 0 {
                stream.close().await?;
                return io::Result::Ok(());
            }
            stream.write_all(&buffer[..length]).await?;
            bytes += length;
        }
    }
    .await;
    match result {
        Ok(()) => Ok((bytes, false)),
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
            ) =>
        {
            Ok((bytes, true))
        }
        Err(error) => Err(error.into()),
    }
}

async fn connect(handle: &ReactorHandle) -> Result<()> {
    let stream = TcpStream::connect(handle, peer(8001), OPTIONS).await?;
    ensure!(stream.peer_addr()? == peer(8001), "wrong peer address");
    let (mut reader, mut writer) = stream.split();
    let send = async {
        let mut buffer = [0; 8192];
        let mut partial = false;
        for offset in (0..MIB).step_by(buffer.len()) {
            for (index, byte) in buffer.iter_mut().enumerate() {
                *byte = pattern(offset + index);
            }
            let mut sent = 0;
            while sent < buffer.len() {
                let remaining = buffer.len() - sent;
                let length = writer.write(&buffer[sent..]).await?;
                ensure!(length > 0, "zero-byte TCP write");
                partial |= length < remaining;
                sent += length;
            }
        }
        writer.close().await?;
        ensure!(partial, "active client did not exercise partial writes");
        Result::<()>::Ok(())
    };
    let receive = async {
        let mut received = 0;
        let mut buffer = [0; 8192];
        loop {
            let length = reader.read(&mut buffer).await?;
            if length == 0 {
                break;
            }
            ensure!(received + length <= MIB, "excess echo data");
            for (index, byte) in buffer[..length].iter().enumerate() {
                ensure!(
                    *byte == pattern(received + index),
                    "echo corruption at {}",
                    received + index
                );
            }
            received += length;
        }
        ensure!(received == MIB, "incomplete echo: {received}");
        Result::<()>::Ok(())
    };
    tokio::try_join!(send, receive)?;
    println!(
        "PASS: active TCP open and exact {MIB}-byte echo; partial writes and write-half close"
    );
    Ok(())
}

async fn connect_timeout(handle: &ReactorHandle) -> Result<()> {
    let started = Instant::now();
    let options = TcpOptions {
        timeout: Some(Duration::from_secs(2)),
        ..OPTIONS
    };
    match TcpStream::connect(handle, peer(8002), options).await {
        Ok(_) => anyhow::bail!("blackholed TCP connection unexpectedly succeeded"),
        Err(error) => ensure!(
            error.kind() == io::ErrorKind::TimedOut,
            "wrong connect error: {error}"
        ),
    }
    ensure!(
        started.elapsed() >= Duration::from_secs(2),
        "connection failed before its timeout"
    );
    println!(
        "PASS: TCP connection timed out without TCP replies ({:?})",
        started.elapsed()
    );
    Ok(())
}

async fn cancel_connects(handle: &ReactorHandle) -> Result<()> {
    for _ in 0..32 {
        ensure!(
            handle.socket_count() == 0,
            "cancelled connect left a socket"
        );
        ensure!(
            timeout(
                Duration::from_millis(10),
                TcpStream::connect(handle, peer(8002), OPTIONS)
            )
            .await
            .is_err(),
            "connect completed before cancellation"
        );
        timeout(Duration::from_secs(1), async {
            while handle.socket_count() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .context("cancelled connect was not reclaimed")?;
    }
    println!("PASS: cancelled 32 pending connects without socket accumulation");
    Ok(())
}

async fn cancel_read(handle: &ReactorHandle, control: Control) -> Result<()> {
    let mut listener = TcpListener::bind(handle, 8000, 1, OPTIONS)?;
    control.events.send(Event::Ready)?;
    let mut stream = listener.accept().await?;
    let mut buffer = [0; 64];
    ensure!(
        timeout(Duration::from_millis(10), stream.read(&mut buffer))
            .await
            .is_err(),
        "read was not pending"
    );
    control.events.send(Event::ReadCancelled)?;
    let length = stream.read(&mut buffer).await?;
    ensure!(
        &buffer[..length] == b"after-cancel",
        "cancelled read consumed data"
    );
    stream.write_all(&buffer[..length]).await?;
    ensure!(stream.read(&mut buffer).await? == 0, "expected peer EOF");
    stream.close().await?;
    println!("PASS: cancelled read preserved bytes and replaced its waker");
    Ok(())
}

async fn shutdown_pending(handle: &ReactorHandle) -> Result<()> {
    let mut listener = TcpListener::bind(handle, 8000, 1, OPTIONS)?;
    let stop = handle.clone();
    let trigger = async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        stop.shutdown();
    };
    let wait = async {
        match listener.accept().await {
            Ok(_) => anyhow::bail!("unexpected connection during shutdown test"),
            Err(error) => ensure!(
                error.kind() == io::ErrorKind::BrokenPipe,
                "wrong shutdown error: {error}"
            ),
        }
        Result::<()>::Ok(())
    };
    let ((), result) = tokio::join!(trigger, wait);
    result?;
    println!("PASS: reactor shutdown woke a pending accept");
    Ok(())
}

fn pattern(offset: usize) -> u8 {
    (offset as u8).wrapping_mul(31) ^ 0xa5
}
