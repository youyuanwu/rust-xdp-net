//! Single-connection TCP fixture solely for pausing the owning reactor.

use std::{
    cell::Cell,
    future::{Future, poll_fn},
    rc::Rc,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc::{Receiver, SyncSender, TryRecvError},
    },
    task::Poll,
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail, ensure};
use futures_util::io::{AsyncReadExt, AsyncWriteExt};
use smoltcp::{
    iface::{Config, Interface},
    time::Instant,
    wire::{EthernetAddress, IpCidr, Ipv4Address},
};
use tokio::task::LocalSet;
use xdp_net::{
    XdpDevice, XdpMode,
    arp::ArpFanout,
    runtime::Reactor,
    tcp::{TcpListener, TcpOptions},
};

use super::workers::{CONTROL_TIMEOUT, Command, Event, WorkerReport};
use crate::{NamespaceGuard, packets::check_ownership};

#[derive(Clone, Copy, Debug, Default)]
pub struct TcpReport {
    pub accepted: usize,
    pub closed: usize,
    pub bytes: usize,
    pub heartbeat: u64,
}

pub(super) fn run(
    namespace: &str,
    queue: usize,
    fanout: ArpFanout,
    commands: Receiver<Command>,
    events: SyncSender<Event>,
    failed: &AtomicBool,
) -> Result<WorkerReport> {
    let _entered = NamespaceGuard::enter(namespace)?;
    tokio::runtime::Builder::new_current_thread().enable_time().build()?
        .block_on(LocalSet::new().run_until(async {
            let mut device = XdpDevice::open_on_queue("server0", queue.try_into()?, XdpMode::Native)?
                .with_arp_fanout(fanout)?;
            let mut config = Config::new(EthernetAddress([2, 0, 0, 0, 0, 2]).into());
            config.random_seed = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64 ^ queue as u64;
            let mut interface = Interface::new(config, &mut device, Instant::ZERO);
            interface.update_ip_addrs(|addresses| {
                addresses.push(IpCidr::new(Ipv4Address::new(192, 0, 2, 2).into(), 24)).expect("one IP fits");
            });
            let reactor = Reactor::new(device, interface);
            let handle = reactor.handle();
            let paused = Cell::new(false);
            let tcp = Rc::new(Cell::new(TcpReport::default()));
            let snapshot = || {
                let stats = handle.statistics();
                WorkerReport {
                    queue, thread_id: thread::current().id(), paused: paused.get(),
                    rounds: stats.rounds, frames: stats.frames, counters: stats.counters,
                    arp: stats.arp, tcp: Some(tcp.get()),
                }
            };
            let mut reactor = std::pin::pin!(reactor.run());
            let driving = poll_fn(|cx| {
                if paused.get() { Poll::Pending } else { reactor.as_mut().poll(cx) }
            });
            let application = async {
                let mut listener = TcpListener::bind(&handle, 8000, 1, TcpOptions::default())?;
                events.try_send(Event::Ready(snapshot()))?;
                let work = async {
                    let mut stream = listener.accept().await?;
                    tcp.set(TcpReport { accepted: 1, ..tcp.get() });
                    drop(listener);
                    let mut bytes = 0;
                    let mut buffer = [0; 4096];
                    loop {
                        let length = stream.read(&mut buffer).await?;
                        if length == 0 { break; }
                        stream.write_all(&buffer[..length]).await?;
                        bytes += length;
                    }
                    stream.close().await?;
                    drop(stream);
                    tcp.set(TcpReport { closed: 1, bytes, ..tcp.get() });
                    std::future::pending::<()>().await;
                    Result::<()>::Ok(())
                };
                let mut work = Box::pin(work);
                let mut timer = tokio::time::interval(Duration::from_millis(1));
                loop {
                    tokio::select! {
                        result = &mut work => result?,
                        _ = timer.tick() => {
                            tcp.set(TcpReport { heartbeat: tcp.get().heartbeat + 1, ..tcp.get() });
                            ensure!(!failed.load(Ordering::SeqCst), "queue {queue}: worker group failed");
                            match commands.try_recv() {
                                Ok(Command::Stop) => break,
                                Ok(command @ (Command::Pause | Command::Resume | Command::Snapshot)) => {
                                    match command {
                                        Command::Pause => paused.set(true),
                                        Command::Resume => paused.set(false),
                                        _ => {}
                                    }
                                    events.try_send(Event::Report(snapshot()))?;
                                }
                                Ok(_) => bail!("queue {queue}: invalid TCP pause command"),
                                Err(TryRecvError::Disconnected) => bail!("queue {queue} controller disconnected"),
                                Err(TryRecvError::Empty) => {}
                            }
                        }
                    }
                }
                paused.set(false);
                drop(work);
                tokio::time::timeout(CONTROL_TIMEOUT, async {
                    while handle.socket_count() != 0 { tokio::task::yield_now().await; }
                }).await.context("TCP pause fixture close deadline")?;
                handle.shutdown();
                Result::<()>::Ok(())
            };
            let (device, ()) = tokio::try_join!(driving, application)?;
            check_ownership(device.packet_socket())?;
            ensure!(handle.socket_count() == 0, "queue {queue} retained TCP sockets");
            let kernel = device.packet_socket().kernel_statistics()?;
            ensure!(kernel.rx_invalid_descs() == 0 && kernel.tx_invalid_descs() == 0,
                "queue {queue}: invalid descriptors: {kernel:?}");
            let mut report = snapshot();
            report.frames = device.packet_socket().frame_counts();
            report.counters = device.packet_socket().counters();
            events.try_send(Event::Drained)?;
            ensure!(matches!(commands.recv_timeout(CONTROL_TIMEOUT * 2)?, Command::Release),
                "queue {queue}: missing group release after TCP drain");
            Ok(report)
        }))
}
