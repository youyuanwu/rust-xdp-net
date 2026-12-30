//! Optional Tokio runner for applications with one thread-local stack per queue.

use std::{
    any::Any,
    ffi::CString,
    future::Future,
    io,
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    sync::mpsc::{self, SyncSender},
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, ensure};
use smoltcp::{
    iface::{Config, Interface},
    time::Instant as StackInstant,
    wire::{EthernetAddress, Ipv4Address, Ipv4Cidr},
};
use tokio::{sync::watch, task::LocalSet};

use crate::{
    ArpQueue, PollMode, QueueConfig, TokioRuntime, XdpDevice, XdpMode, XdpStatistics,
    arp::ArpFanout,
    runtime::{NetworkPoller, Reactor, ReactorHandle, ReactorStats},
    tcp::{PortRegistry, RssConfig},
    udp::{PortRegistry as UdpPortRegistry, RssConfig as UdpRssConfig},
};

const STARTUP_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Default)]
struct Lifecycle {
    worker_count: usize,
    started: bool,
    shutdown_requested: bool,
    finished_applications: usize,
    stopped_workers: usize,
    failed: bool,
}

/// Thread-safe, cloneable group shutdown request and notification.
///
/// The runner installs no process signal handlers. Requesting shutdown cancels
/// unfinished application futures and aborts remaining sockets; it is not an
/// application-level graceful-drain protocol. This is not async-signal-safe.
#[derive(Clone, Debug)]
pub struct ShutdownHandle {
    state: watch::Sender<Lifecycle>,
}

impl Default for ShutdownHandle {
    fn default() -> Self {
        Self {
            state: watch::channel(Lifecycle::default()).0,
        }
    }
}

impl ShutdownHandle {
    /// Request shutdown of all workers without waiting for them to exit.
    pub fn request(&self) {
        self.state
            .send_modify(|state| state.shutdown_requested = true);
    }

    /// Whether a group shutdown request has already been recorded.
    pub fn is_requested(&self) -> bool {
        self.state.borrow().shutdown_requested
    }

    /// Wait for a request, including one made before this future is polled.
    ///
    /// Do not rely on asynchronous cleanup after notification: the runner also
    /// cancels unfinished callbacks. Finish protocol-specific draining before
    /// requesting group shutdown if it is required.
    pub async fn cancelled(&self) {
        self.state
            .subscribe()
            .wait_for(|state| state.shutdown_requested)
            .await
            .expect("this handle retains a sender");
    }

    fn fail(&self) {
        self.state.send_modify(|state| {
            state.failed = true;
            state.shutdown_requested = true;
        });
    }
}

/// Construct application sockets/futures inside this queue's owning thread.
///
/// This context and TCP/UDP handles remain thread-local. `spawn_local` is available;
/// await application tasks before returning if they must complete. Tasks still
/// running at group shutdown are cancelled with their worker's LocalSet.
pub struct WorkerContext {
    /// Interface queue owned by this worker.
    pub queue_id: u32,
    /// Thread-local handle for opening and managing sockets on this queue.
    pub reactor: ReactorHandle,
    /// Shared control handle for stopping the worker group.
    pub shutdown: ShutdownHandle,
}

/// Final queue snapshot, captured after TX reclamation and before closing the socket.
#[derive(Clone, Copy, Debug)]
pub struct QueueStats {
    /// Interface queue that produced these shutdown statistics.
    pub queue_id: u32,
    /// Descriptor and frame capacities used by this worker.
    pub config: QueueConfig,
    /// Final snapshot of worker activity and frame ownership.
    pub reactor: ReactorStats,
    /// AF_XDP socket counters read from the kernel at shutdown.
    pub kernel: XdpStatistics,
}

/// Configures a dedicated interface and runs one application callback per queue.
///
/// Defaults to queue zero, generic XDP, and AF_XDP copy mode. Multiple queues
/// require all network ARP on the selected producer. Stable ingress steering
/// is a deployment prerequisite; this runner configures neither RSS nor TC.
pub struct XdpApp {
    interface: String,
    address: Ipv4Cidr,
    gateway: Option<Ipv4Address>,
    queues: Vec<u32>,
    config: QueueConfig,
    arp_queue: ArpQueue,
    mode: XdpMode,
    poll_mode: PollMode,
    shutdown: ShutdownHandle,
    rss: Option<RssConfig>,
    udp_rss: Option<UdpRssConfig>,
}

impl XdpApp {
    /// Configure queue zero on the dedicated interface with the supplied userspace IPv4 prefix.
    pub fn new(interface: impl Into<String>, address: Ipv4Cidr) -> Self {
        Self {
            interface: interface.into(),
            address,
            gateway: None,
            queues: vec![0],
            config: QueueConfig::default(),
            arp_queue: ArpQueue::First,
            mode: XdpMode::Generic,
            poll_mode: PollMode::Busy,
            shutdown: ShutdownHandle::default(),
            rss: None,
            udp_rss: None,
        }
    }

    /// Select the interface queue IDs to open, with one worker per queue.
    pub fn queues(mut self, queues: impl IntoIterator<Item = u32>) -> Self {
        self.queues = queues.into_iter().collect();
        self
    }

    /// Set RX/fill and TX/completion ring sizes (default 256 each).
    /// Both must be nonzero powers of two. Does not change the polling budget.
    pub fn descriptors(mut self, rx: u16, tx: u16) -> Self {
        self.config.rx_descriptors = rx;
        self.config.tx_descriptors = tx;
        self
    }

    /// Set separate RX and TX frame counts per worker (default 512 each).
    /// Each count must cover at least its corresponding descriptor ring.
    pub fn frames_per_queue(mut self, rx: u32, tx: u32) -> Self {
        self.config.rx_frames = rx;
        self.config.tx_frames = tx;
        self
    }

    /// Select the sole wire ARP producer. Does not program NIC steering.
    pub fn arp_queue(mut self, queue: ArpQueue) -> Self {
        self.arp_queue = queue;
        self
    }

    /// Choose generic or native XDP attachment independently of the worker polling policy.
    pub fn mode(mut self, mode: XdpMode) -> Self {
        self.mode = mode;
        self
    }

    /// Select reactor scheduling independently of the XDP attachment mode.
    /// Defaults to busy polling. Readiness registration errors fail startup.
    pub fn poll_mode(mut self, mode: PollMode) -> Self {
        self.poll_mode = mode;
        self
    }

    /// Set an on-link IPv4 default gateway on every worker's userspace stack.
    ///
    /// The gateway must be a usable address in the configured subnet, distinct
    /// from the service address. No Linux routes or NIC settings are changed.
    pub fn gateway(mut self, gateway: Ipv4Address) -> Self {
        self.gateway = Some(gateway);
        self
    }

    /// Clone the group shutdown handle before entering the blocking runner.
    pub fn shutdown_handle(&self) -> ShutdownHandle {
        self.shutdown.clone()
    }

    /// Enable RSS-aware client ports for externally verified receive placement.
    ///
    /// Prefer `RssConfig::query` on a dedicated NIC. All table queues must have a
    /// worker; no NIC settings are changed. Defaults retain the active-open guard.
    pub fn tcp_active_open_rss(mut self, rss: RssConfig) -> Self {
        self.rss = Some(rss);
        self
    }

    /// Compatibility alias for [`Self::tcp_active_open_rss`].
    pub fn rss(self, rss: RssConfig) -> Self {
        self.tcp_active_open_rss(rss)
    }

    /// Enable fixed-peer UDP clients using a protocol-specific UDP RSS policy.
    ///
    /// Prefer `udp::RssConfig::query` on a dedicated NIC. All table queues need
    /// workers; no NIC settings are changed. Ordinary UDP binds remain guarded.
    ///
    /// TCP and UDP policies cannot be interchanged:
    /// ```compile_fail
    /// use xdp_net::{XdpApp, tcp::RssConfig};
    /// let tcp = RssConfig::from_verified_parameters(vec![0; 16], vec![0]).unwrap();
    /// let app = XdpApp::new("dedicated0", "192.0.2.2/24".parse().unwrap()).udp_client_rss(tcp);
    /// ```
    pub fn udp_client_rss(mut self, rss: UdpRssConfig) -> Self {
        self.udp_rss = Some(rss);
        self
    }

    /// Compatibility alias for [`Self::udp_client_rss`].
    pub fn udp_rss(self, rss: UdpRssConfig) -> Self {
        self.udp_client_rss(rss)
    }

    fn validate(&self) -> Result<u32> {
        self.config.validate()?;
        ensure!(!self.queues.is_empty(), "at least one queue is required");
        let producer = match self.arp_queue {
            ArpQueue::First if self.queues.len() == 1 => self.queues[0],
            ArpQueue::First => 0,
            ArpQueue::Last => *self.queues.iter().max().expect("nonempty queue list"),
            ArpQueue::Index(id) => id,
        };
        ensure!(
            self.queues.contains(&producer),
            "ARP settings require queue {producer}"
        );
        for (index, queue) in self.queues.iter().enumerate() {
            ensure!(
                !self.queues[..index].contains(queue),
                "duplicate queue {queue}"
            );
        }
        if let Some(rss) = &self.rss {
            rss.validate_interface(&self.interface, &self.queues)?;
        }
        if let Some(rss) = &self.udp_rss {
            rss.validate_interface(&self.interface, &self.queues)?;
        }
        let address = self.address.address();
        ensure!(
            !address.is_unspecified()
                && !address.is_multicast()
                && !address.is_broadcast()
                && !address.is_loopback(),
            "expected a unicast, non-loopback service address"
        );
        if let Some(gateway) = self.gateway {
            ensure!(
                !gateway.is_unspecified()
                    && !gateway.is_multicast()
                    && !gateway.is_broadcast()
                    && !gateway.is_loopback(),
                "expected a unicast, non-loopback gateway"
            );
            ensure!(
                gateway != address,
                "gateway must differ from service address"
            );
            ensure!(
                self.address.contains_addr(&gateway),
                "gateway must be on-link in the configured subnet"
            );
            ensure!(
                self.address.broadcast() != Some(gateway)
                    && (self.address.prefix_len() >= 31
                        || self.address.network().address() != gateway),
                "gateway must not be the subnet network or broadcast address"
            );
        }
        Ok(producer)
    }

    /// Block until every callback finishes, a shutdown is requested, or a worker fails.
    ///
    /// Each worker owns a current-thread Tokio runtime and LocalSet. The factory
    /// is shared between workers, but its future need not be `Send`. It is called
    /// only after all queue-local stacks are prepared; application listener
    /// readiness remains the application's responsibility.
    ///
    /// A successful callback does not stop its reactor until group shutdown, so
    /// the producer can continue serving ARP. Errors/panics stop the entire group
    /// and are returned with queue context. When all callbacks finish normally,
    /// remaining sockets are aborted and local tasks cancelled before TX is drained.
    /// Callbacks must await application work they want to finish before returning.
    /// Explicit shutdown cancels unfinished callbacks and aborts sockets. On
    /// reactor failure, ready socket errors can be observed before cancellation.
    /// Local tasks are dropped, queued TX reclaimed, and workers joined in either case.
    /// TX recovery and worker joining have no shutdown deadlines.
    ///
    /// Use a dedicated interface, never the host uplink. No gateway is configured
    /// unless explicitly supplied with [`Self::gateway`].
    /// Multi-queue active connects require opt-in verified RSS placement. A worker that cannot start
    /// has a five-second readiness deadline. This blocking runner retains its
    /// scoped worker threads until they stop; stalled TX or application code can
    /// make it wait indefinitely. Dropping/aborting an async task or spawn_blocking
    /// handle around this call cannot cancel its running OS threads. Use the
    /// lower-level Reactor future when caller-controlled cancellation is required.
    pub fn run<F, Fut>(self, factory: F) -> Result<()>
    where
        F: Fn(WorkerContext) -> Fut + Send + Sync,
        Fut: Future<Output = Result<()>>,
    {
        self.run_with_stats(factory).map(drop)
    }

    /// Like [`Self::run`], returning final counters in configured queue order.
    /// Kernel statistics are queried only during shutdown, not on every poll.
    pub fn run_with_stats<F, Fut>(self, factory: F) -> Result<Vec<QueueStats>>
    where
        F: Fn(WorkerContext) -> Fut + Send + Sync,
        Fut: Future<Output = Result<()>>,
    {
        let producer = self.validate()?;
        ensure!(
            !self.shutdown.is_requested(),
            "shutdown was requested before startup"
        );
        let mac = interface_mac(&self.interface)?;
        ensure!(mac.is_unicast(), "interface MAC must be unicast");
        let fanouts = if self.queues.len() > 1 {
            ArpFanout::with_producer(&self.queues, producer)?
                .into_iter()
                .map(Some)
                .collect()
        } else {
            vec![None]
        };
        self.shutdown
            .state
            .send_modify(|state| state.worker_count = self.queues.len());
        let resources = WorkerResources::default();
        thread::scope(|scope| {
            let mut workers = Vec::new();
            let startup = (|| -> Result<()> {
                for (&queue, fanout) in self.queues.iter().zip(fanouts) {
                    let (ready, received) = mpsc::sync_channel(1);
                    let (app, resources, factory) = (&self, &resources, &factory);
                    let worker = thread::Builder::new()
                        .name(format!("xdp-{queue}"))
                        .spawn_scoped(scope, move || {
                            let result =
                                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                    worker(app, queue, mac, fanout, ready, resources, factory)
                                }))
                                .map_err(panic_error)
                                .and_then(|result| result);
                            if result.is_err() {
                                app.shutdown.fail();
                            }
                            result
                        })?;
                    workers.push((queue, worker));
                    received
                        .recv_timeout(STARTUP_TIMEOUT)
                        .with_context(|| format!("queue {queue} did not become ready"))?;
                }
                self.shutdown
                    .state
                    .send_modify(|state| state.started = true);
                Ok(())
            })();
            let mut errors = Vec::new();
            if let Err(error) = startup {
                errors.push(format!("startup: {error:#}"));
                self.shutdown.fail();
            }
            let mut stats = Vec::with_capacity(workers.len());
            for (queue, worker) in workers {
                match worker.join().map_err(panic_error).and_then(|result| result) {
                    Ok(snapshot) => stats.push(snapshot),
                    Err(error) => errors.push(format!("queue {queue}: {error:#}")),
                }
            }
            ensure!(
                errors.is_empty(),
                "XDP application failed: {}",
                errors.join("; ")
            );
            Ok(stats)
        })
    }
}

#[derive(Default)]
struct WorkerResources {
    tcp: PortRegistry,
    udp: UdpPortRegistry,
}

fn interface_mac(interface: &str) -> Result<EthernetAddress> {
    let name = CString::new(interface).context("invalid interface name")?;
    ensure!(
        name.as_bytes_with_nul().len() <= libc::IFNAMSIZ,
        "interface name is too long"
    );
    // SAFETY: this creates a fresh descriptor exclusively owned below.
    let fd = unsafe { libc::socket(libc::AF_INET, libc::SOCK_DGRAM | libc::SOCK_CLOEXEC, 0) };
    ensure!(
        fd >= 0,
        "create interface query socket: {}",
        io::Error::last_os_error()
    );
    // SAFETY: fd was created successfully and ownership has not been transferred.
    let fd = unsafe { OwnedFd::from_raw_fd(fd) };
    // SAFETY: ifreq's C fields permit zero initialization before setting its name.
    let mut request: libc::ifreq = unsafe { std::mem::zeroed() };
    for (destination, source) in request.ifr_name.iter_mut().zip(name.as_bytes_with_nul()) {
        *destination = *source as libc::c_char;
    }
    // Unlike sysfs mounts, this query follows the calling thread's network namespace.
    // SAFETY: request is initialized and writable with the matching ioctl ABI.
    let result = unsafe { libc::ioctl(fd.as_raw_fd(), libc::SIOCGIFHWADDR, &mut request) };
    ensure!(
        result == 0,
        "query MAC on {interface}: {}",
        io::Error::last_os_error()
    );
    // SAFETY: SIOCGIFHWADDR initialized the hardware-address union member.
    let address = unsafe { request.ifr_ifru.ifru_hwaddr };
    ensure!(
        address.sa_family == libc::ARPHRD_ETHER,
        "{interface} is not Ethernet"
    );
    Ok(EthernetAddress(std::array::from_fn(|index| {
        address.sa_data[index] as u8
    })))
}

fn panic_error(payload: Box<dyn Any + Send>) -> anyhow::Error {
    let message = payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .unwrap_or("non-string panic payload");
    anyhow::anyhow!("worker panicked: {message}")
}

fn worker<F, Fut>(
    app: &XdpApp,
    queue: u32,
    mac: EthernetAddress,
    fanout: Option<ArpFanout>,
    ready: SyncSender<()>,
    resources: &WorkerResources,
    factory: &F,
) -> Result<QueueStats>
where
    F: Fn(WorkerContext) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let mut builder = tokio::runtime::Builder::new_current_thread();
    if app.poll_mode != PollMode::Busy {
        builder.enable_io();
    }
    let runtime = builder.enable_time().build()?;
    let (mut device, handle, result) = {
        let local = LocalSet::new();
        runtime.block_on(local.run_until(async {
            let reactor = prepare_reactor(app, queue, mac, fanout, resources)?;
            let network = NetworkPoller::new(TokioRuntime, reactor, app.poll_mode)?;
            let handle = network.handle();
            let context = WorkerContext {
                queue_id: queue,
                reactor: handle.clone(),
                shutdown: app.shutdown.clone(),
            };
            ready.try_send(())?;
            let application = run_application(context, factory);
            let driving = async {
                let (device, result) = network.run_retaining_device().await;
                let result = result.and_then(|()| {
                    ensure!(
                        app.shutdown.is_requested(),
                        "reactor stopped before group shutdown"
                    );
                    Ok(())
                });
                if result.is_err() {
                    app.shutdown.fail();
                }
                (device, result)
            };
            let ((device, driving), application) = tokio::join!(driving, application);
            let result = combine_worker_results(driving, application);
            Ok::<_, anyhow::Error>((device, handle, result))
        }))?
    };
    let cleanup = runtime.block_on(drain_and_validate(&mut device, &handle, queue));
    let result = combine_worker_results(result, cleanup.context("worker cleanup"));
    if result.is_err() {
        app.shutdown.fail();
    }
    app.shutdown
        .state
        .send_modify(|state| state.stopped_workers += 1);
    // Retain the device's ARP endpoint until every reactor has stopped.
    runtime.block_on(async {
        app.shutdown
            .state
            .subscribe()
            .wait_for(|state| state.stopped_workers == state.worker_count || state.failed)
            .await
            .expect("runner retains a lifecycle sender");
    });
    drop(device);
    result
}

fn prepare_reactor(
    app: &XdpApp,
    queue: u32,
    mac: EthernetAddress,
    fanout: Option<ArpFanout>,
    resources: &WorkerResources,
) -> Result<Reactor> {
    let mut device = XdpDevice::open_with_config(&app.interface, queue, app.mode, app.config)?;
    if let Some(fanout) = fanout {
        device = device.with_arp_fanout(fanout)?;
    }
    let mut config = Config::new(mac.into());
    config.random_seed =
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64 ^ u64::from(queue);
    let mut interface = Interface::new(config, &mut device, StackInstant::ZERO);
    interface.update_ip_addrs(|addresses| {
        addresses
            .push(app.address.into())
            .expect("one address fits");
    });
    if let Some(gateway) = app.gateway {
        interface
            .routes_mut()
            .add_default_ipv4_route(gateway)
            .context("configure IPv4 default gateway")?;
    }
    let mut reactor = Reactor::new_with_port_registries(
        device,
        interface,
        resources.tcp.clone(),
        resources.udp.clone(),
    );
    if let Some(rss) = &app.rss {
        reactor = reactor.with_rss(rss.clone())?;
    }
    if let Some(rss) = &app.udp_rss {
        reactor = reactor.with_udp_rss(rss.clone())?;
    }
    Ok(reactor)
}

async fn run_application<F, Fut>(context: WorkerContext, factory: &F) -> Result<()>
where
    F: Fn(WorkerContext) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let handle = context.reactor.clone();
    let shutdown = context.shutdown.clone();
    let work = async {
        shutdown
            .state
            .subscribe()
            .wait_for(|state| state.started)
            .await
            .context("startup gate disconnected")?;
        factory(context).await?;
        shutdown.state.send_modify(|state| {
            state.finished_applications += 1;
            if state.finished_applications == state.worker_count {
                state.shutdown_requested = true;
            }
        });
        shutdown.cancelled().await;
        Ok::<(), anyhow::Error>(())
    };
    let result = tokio::select! {
        biased;
        result = work => result,
        () = shutdown.cancelled() => Ok(())
    };
    if result.is_err() {
        shutdown.fail();
    }
    handle.shutdown();
    result
}

async fn drain_and_validate(
    device: &mut XdpDevice,
    handle: &ReactorHandle,
    queue: u32,
) -> Result<QueueStats> {
    let config = device.packet_socket().config();
    while device.packet_socket().frame_counts().tx_free != config.tx_frames as usize {
        device.progress().context("worker TX recovery")?;
        crate::runtime::yield_now().await;
    }
    handle.record_device_statistics(device);
    ensure!(
        handle.socket_count() == 0,
        "queue {queue} retained sockets after local task cancellation"
    );
    let socket = device.packet_socket();
    let frames = socket.frame_counts();
    ensure!(
        frames == socket.pool.audit_counts()
            && frames.tx_free == config.tx_frames as usize
            && frames.tx_reserved == 0
            && frames.tx_pending == 0
            && frames.tx_in_flight == 0
            && frames.rx_borrowed == 0
            && frames.rx_refill + frames.rx_kernel + frames.rx_ready == config.rx_frames as usize,
        "queue {queue} incomplete frame ownership recovery: {frames:?}"
    );
    let counters = socket.counters();
    ensure!(
        counters.tx_queued == counters.tx_submitted
            && counters.tx_submitted == counters.tx_completed,
        "queue {queue} incomplete TX reclamation: {counters:?}"
    );
    let kernel = socket.kernel_statistics()?;
    ensure!(
        kernel.rx_invalid_descs() == 0 && kernel.tx_invalid_descs() == 0,
        "queue {queue} invalid descriptors: {kernel:?}"
    );
    Ok(QueueStats {
        queue_id: queue,
        config,
        reactor: handle.statistics(),
        kernel,
    })
}

fn combine_worker_results<T>(primary: Result<()>, secondary: Result<T>) -> Result<T> {
    match (primary, secondary) {
        (Err(primary), Err(secondary)) => {
            Err(primary.context(format!("worker also failed: {secondary:#}")))
        }
        (Err(error), Ok(_)) => Err(error),
        (Ok(()), result) => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reject_invalid_queue_resources_before_interface_lookup() {
        for (rx, tx, rx_frames, tx_frames, expected) in [
            (0, 16, 32, 32, "RX descriptors"),
            (16, 24, 32, 32, "TX descriptors"),
            (64, 16, 63, 32, "RX frames"),
            (16, 64, 32, 63, "TX frames"),
            (16, 16, u32::MAX, 32, "frame count overflow"),
        ] {
            let error = XdpApp::new("nonexistent", "192.0.2.2/24".parse().unwrap())
                .descriptors(rx, tx)
                .frames_per_queue(rx_frames, tx_frames)
                .run(|_| async { Ok(()) })
                .unwrap_err();
            assert!(error.to_string().contains(expected), "{error:#}");
        }
    }

    #[test]
    fn arp_uses_queue_ids_not_worker_positions() {
        let app = || XdpApp::new("nonexistent", "192.0.2.2/24".parse().unwrap());
        assert_eq!(app().queues([5]).validate().unwrap(), 5);
        assert_eq!(app().queues([7, 0, 3]).validate().unwrap(), 0);
        assert_eq!(
            app()
                .queues([7, 0, 3])
                .arp_queue(ArpQueue::Last)
                .validate()
                .unwrap(),
            7
        );
        assert_eq!(
            app()
                .queues([7, 3])
                .arp_queue(ArpQueue::Index(3))
                .validate()
                .unwrap(),
            3
        );
        assert!(
            app()
                .queues([7, 0, 3])
                .arp_queue(ArpQueue::Index(1))
                .validate()
                .is_err()
        );
    }

    #[test]
    fn invalid_queue_selection_fails_before_interface_lookup() {
        for (queues, expected) in [
            (vec![], "at least one queue"),
            (vec![0, 0], "duplicate queue"),
            (vec![1, 2], "require queue 0"),
        ] {
            let result = XdpApp::new("nonexistent", "192.0.2.2/24".parse().unwrap())
                .queues(queues)
                .run(|_| async { Ok(()) });
            assert!(format!("{:#}", result.unwrap_err()).contains(expected));
        }
    }

    #[test]
    fn invalid_gateway_fails_before_interface_lookup() {
        for (gateway, expected) in [
            ("0.0.0.0", "unicast"),
            ("224.0.0.1", "unicast"),
            ("255.255.255.255", "unicast"),
            ("127.0.0.1", "unicast"),
            ("192.0.2.2", "differ from service address"),
            ("198.51.100.1", "on-link"),
            ("192.0.2.0", "network or broadcast"),
            ("192.0.2.255", "network or broadcast"),
        ] {
            let result = XdpApp::new("nonexistent", "192.0.2.2/24".parse().unwrap())
                .gateway(gateway.parse().unwrap())
                .run(|_| async { Ok(()) });
            assert!(
                format!("{:#}", result.unwrap_err()).contains(expected),
                "unexpected validation error for {gateway}"
            );
        }
    }

    #[test]
    fn gateway_validation_respects_the_configured_prefix() {
        for (address, gateway) in [
            ("192.0.2.2/24", "192.0.2.1"),
            ("192.0.2.2/30", "192.0.2.1"),
            ("192.0.2.0/31", "192.0.2.1"),
            ("192.0.2.1/31", "192.0.2.0"),
        ] {
            XdpApp::new("nonexistent", address.parse().unwrap())
                .gateway(gateway.parse().unwrap())
                .validate()
                .unwrap();
        }
        assert!(
            XdpApp::new("nonexistent", "192.0.2.2/32".parse().unwrap())
                .gateway("192.0.2.1".parse().unwrap())
                .validate()
                .is_err()
        );
    }
}
