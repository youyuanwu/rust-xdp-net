# Usage and testing reference

For a quick start and crate guides, see the [repository README](../README.md).
Commands and dependency paths below assume the repository root.

Linux AF_XDP packet I/O and thread-local async TCP/UDP using
[xsk-rs](https://github.com/DouglasGray/xsk-rs), libxdp, and smoltcp.
Tokio LocalSet, HTTP/1.1, HTTP/2, and single-queue axum interoperability through
[`xdp-net-http`](../crates/xdp-net-http) and published
[http-local](https://crates.io/crates/http-local) are verified.
Two-queue raw delivery and worker-local passive TCP are verified, including
shared-IP/port flow ownership and bounded ARP-reply sharing.
Opt-in two-queue UDP servers verify the same worker/ARP infrastructure with
fixed service ports and explicit flow steering.
Optional OpenSSL TLS clients/servers and HTTP/2 ALPN are verified.
Single-queue unary and streaming gRPC through `xdp-net-tonic` are also verified.
Multi-queue framework acceptance remains follow-up work.
See the [design](Design.md) for the architecture and the dedicated
[multi-queue design](MultiQueue.md) for the next milestone.
The [ARP design](ARP.md) describes bounded reply sharing and neighbor-cache
ownership.
The proposed [same-NIC design](SameNic.md) covers selective application-IP
redirection while Linux retains OS traffic on the same NIC. It is not implemented;
current constructors and examples still require dedicated interfaces.

## Workspace

| Crate | Purpose |
| --- | --- |
| `xdp-net` | Owned packet pools, smoltcp device, reactor, async TCP/UDP, optional Tokio application runner |
| `xdp-net-http` | Worker-local HTTP/1.1 and HTTP/2 clients/servers, pooling, optional axum and OpenSSL TLS |
| `xdp-net-tonic` | Worker-local gRPC over HTTP/2 and optional standard tonic transport bridges |
| `xdp-net-test` | Test-support library plus raw, TCP, UDP, HTTP, axum, TLS, and gRPC integration tests |
| `xtask` | Unprivileged archive building and supervised prebuilt nextest execution |

Integration tests run Rust code in-process with typed readiness/shutdown
channels and reports. Packet and async TCP helpers are
modules in the `xdp-net-test` library under `src/`, not separate crates or CLI
binaries. Scenario steps and assertions live in modules under `tests/networking/` as
ordinary Rust tests, with TCP scenario bodies directly in the async test module
and helpers only for reused setup. There are no test-generation macros or
scenario dispatchers. A small `main.rs` includes the modules as one
`networking` test binary. Tests reuse the library's topology,
server, capture, and peer helpers, which call `xdp-net` directly and do not
require Python or stdin/stdout control plumbing.

## Prerequisites

- Linux with BPF, AF_XDP, veth, and network namespace support.
- Rust supporting edition 2024, rustfmt, and Clippy.
- [cargo-nextest](https://nexte.st/docs/installation/) on the build and run
  machines; using the same version is recommended.
- Base network tests: `sudo`, `ip` (iproute2), and `timeout` (coreutils).
  TCP cases additionally need `ethtool`; impairment cases need `tc`.
- Native build dependencies. On Ubuntu/Debian:

  ```sh
  sudo -A apt-get install build-essential pkg-config clang libclang-dev libelf-dev zlib1g-dev libssl-dev
  ```

The crate builds vendored libxdp/libbpf; system libxdp is not required.

## Continuous integration

[GitHub Actions CI](../.github/workflows/ci.yml) runs on pull requests, pushes to
`main`, and manual dispatch. It uses `ubuntu-latest`, the Rust/Cargo toolchain pinned
in [rust-toolchain.toml](../rust-toolchain.toml), and one Cargo build job to check
formatting, strict Clippy, the core without Tokio,
unprivileged tests, and API documentation. The Rust setup action automatically
manages Cargo caching between runs.

CI builds the nextest archive as the normal user, then uses the existing
supervised runner for all isolated networking tests. Only dependency installation
and network-test execution use sudo; Cargo never does. Tests use disposable
namespaces/veths, including native-XDP/copy-mode multi-queue cases, not the runner
uplink. Missing kernel capabilities fail explicitly rather than skipping tests.
Physical-NIC RSS and zero-copy validation remain separate deployment gates.

Dependabot groups weekly version updates for workspace Cargo dependencies,
the pinned Rust toolchain, and GitHub Actions into one pull request;
see its [configuration](../.github/dependabot.yml).

## Application runner

Enable the optional `xdp-net/tokio` feature for
[`XdpApp`](../crates/xdp-net/src/app.rs). It owns queue threads, devices, smoltcp
interfaces, reactors, Tokio runtimes/LocalSets, and bounded ARP sharing.
Your callback chooses the listeners, clients, and local tasks to run:

```rust
let app = XdpApp::new("server0", "192.0.2.2/24".parse().expect("valid CIDR"))
    .queues([0, 1])
    .mode(XdpMode::Native);
let shutdown = app.shutdown_handle();

app.run(|worker| async move {
    // Called once per queue. This is your application function.
    my_application(worker).await
})?;
```

`WorkerContext` exposes `queue_id`, a local `reactor` handle for the existing
`TcpListener::bind`/`TcpStream::connect`, single-queue `UdpSocket::bind`, and
opt-in fixed-port `UdpSocket::bind_server` APIs,
and a shared `shutdown` handle.
The factory is `Send + Sync`, but its future and TCP/UDP sockets need not be `Send`.
`spawn_local` is available. The runner is not tied to an echo protocol, one
listener, or a framework.

`run` blocks until all callbacks finish, shutdown is requested, or a worker
fails. A completed callback leaves its reactor alive until group shutdown,
including the selected ARP producer. All stacks are prepared before callbacks
start; readiness of application listeners is up to the application. Normal
callback completion aborts remaining sockets and cancels leftover local tasks
once every callback has finished; await application tasks before returning if
they must complete. External `shutdown.request()` cancels
unfinished callbacks, aborts sockets, and cancels remaining local tasks.
`shutdown.cancelled().await` observes requests, including earlier requests,
but does not guarantee time for asynchronous cleanup after notification.
Errors/panics stop the group and preserve the queue/cause.
Successful worker teardown checks zero live sockets, RX/TX ownership
conservation, complete TX reclamation, and no kernel invalid descriptors.

The runner installs no signal handlers, parses no arguments, and configures no
RSS/TC rules. It configures no gateway unless explicitly requested.
It inherits the calling thread's network namespace;
MAC lookup uses the kernel namespace, not a possibly unrelated sysfs mount.
A five-second startup acknowledgment deadline bounds readiness waits.
Shutdown has no TX-drain or join deadline and no process-abort
watchdog. Normal device release waits for all reactors to stop; stalled TX or
application code can make the blocking runner wait indefinitely. Dropping or
aborting a task/`spawn_blocking` handle around `run` cannot cancel its OS threads.
For caller-controlled cancellation, use the lower-level `Reactor::run()` future:
drop that future directly or abort its spawned task; dropping a Tokio JoinHandle
only detaches it. Single-queue TCP/UDP clients work; multi-queue
TCP active connects require an opt-in RSS placement policy and otherwise return
`Unsupported`. Ordinary multi-queue UDP binds remain unsupported; fixed-peer
clients require their own UDP RSS policy.
The core device/reactor/TCP/UDP APIs remain usable without Tokio.

### Worker polling

`XdpApp::poll_mode` applies to every queue and is independent of generic
versus native XDP attachment. `PollMode::Busy` (default) continuously polls
and yields. `PollMode::Interrupt` waits after one idle round; adaptive mode
counts consecutive idle reactor rounds, not packets or elapsed time:

```rust
use std::num::NonZeroU32;
use xdp_net::{PollMode, XdpApp};

let app = XdpApp::new("server0", "192.0.2.2/24".parse().unwrap())
    .poll_mode(PollMode::Adaptive {
        idle_poll_threshold: NonZeroU32::new(64).unwrap(),
    });
```

The runner uses Tokio and Linux AF_XDP read readiness, not direct control
of NIC interrupts. Registration failure stops startup. An idle worker wakes
for RX, application work, forwarded ARP, shutdown, or the earliest smoltcp
or closing-socket deadline. A 10 ms safety timer also rechecks progress;
this is not a latency guarantee. Each wait restarts the idle count.
Pending TX, buffered RX and runnable application tasks can still keep a
worker busy. `worker.reactor.statistics()` reports `rounds`, `rx_wakes`
(readiness wakes with new packets), `software_wakes` (coalesced notifications)
and `timer_wakes` (including safety rechecks).

### Custom executors

`NetworkPoller<R>` supports all three policies without the `tokio` feature.
Construct it on the owning thread and drive it alongside the local socket
tasks. `Reactor::run()` remains the simpler continuous polling option.

```rust
use xdp_net::{PollMode, runtime::{NetworkPoller, Reactor, Runtime}};

fn start<R: Runtime>(runtime: R, reactor: Reactor) -> anyhow::Result<NetworkPoller<R>> {
    NetworkPoller::new(runtime, reactor, PollMode::Interrupt)
}
```

Use `network.handle()` before moving `network.run()` to a local executor.
Request shutdown through the handle; the future drains TX and returns the
device. Alternatively, call `network.poll_network(cx)` from a custom scheduling
loop. `Ready(())` means check `is_finished()` or schedule another turn after
yielding. `Pending` means all network wakeups are registered. Propagate errors
and drop the poller on failure. Do not block the worker or move the poller
between threads.

Implement [Runtime and FdNotifier](../crates/xdp-net/src/runtime/notifier.rs)
with the executor's monotonic clock, cancellable absolute timers and readable
FD registration. No `Send` or `Sync` bounds are required. The descriptor is
borrowed; own any duplicate needed, and do not read packets through the FD.
On readiness, invoke the supplied ring check once. Only acknowledge the
observed edge if the check succeeds and finds no packets. Stack timers use
the runtime clock; orphan cleanup and shared port holds use real elapsed time.
With the `tokio` feature, `xdp_net::TokioRuntime` supplies this adapter inside
a Tokio runtime with I/O and time enabled. `XdpApp` handles this automatically.

### TCP bridge for external runtimes

The optional `tokio` feature also exposes
[`TcpBridge`](../crates/xdp-net/src/bridge.rs). Native sockets stay worker-local,
while `BridgeTcpStream` and `BridgeTcpListener` can move to ordinary Tokio tasks
or other OS threads. `XdpBridge` is the shared TCP/UDP control handle; `TcpBridge`
remains a compatibility name. The handle is cloneable and `Send + Sync`.
It is a copying compatibility layer, not socket/connection migration.

```rust,no_run
use xdp_net::{XdpApp, bridge::TcpBridge, tcp::TcpOptions};

let bridge = TcpBridge::new([0])?;
let external = bridge.clone();
let app = XdpApp::new("dedicated0", "192.0.2.2/24".parse().expect("valid service CIDR"));
let shutdown = app.shutdown_handle();
std::thread::scope(|scope| {
    let stop = shutdown.clone();
    let backend = scope.spawn(move || {
        let result = app.run(move |worker| {
            let bridge = bridge.clone();
            async move { bridge.run(worker).await }
        });
        if result.is_err() { stop.request(); }
        result
    });
    // Create/run/drop the user's multithreaded Tokio runtime here.
    // Await external.wait_ready(), then use external.listen/connect.
    // Use futures_io traits, or stream.compat() for Tokio traits.
    drop(external);
    shutdown.request();
    backend.join().map_err(|_| anyhow::anyhow!("XdpApp thread panicked"))?
})?;
# Ok::<(), anyhow::Error>(())
```

The runnable [tcp_bridge_echo example](../crates/xdp-net/examples/tcp_bridge_echo.rs)
uses this order: start XdpApp in the background, run a two-thread Tokio
application with `tokio::spawn`, drop the user runtime, then request shutdown and
join XdpApp. It echoes one connection on queue zero in generic/copy mode:

```sh
cargo build -p xdp-net --example tcp_bridge_echo --features tokio --locked --jobs 1
sudo -A target/debug/examples/tcp_bridge_echo server0
```

Use the same queue set in both configurations and the appropriate XDP mode for
the interface (the verified two-queue veth setup requires native mode). `run`
must remain awaited as the worker callback; returning it cancels local relays.
Commands wait for every configured worker to register. Worker exit closes the
bridge permanently and wakes pending operations with explicit errors.
Caller timeouts/cancellation are appropriate while waiting for startup.
The bridge creates no threads, runtimes, NIC settings, or steering rules.

`listen` binds on every configured worker and combines their accepts; stable
service steering and a single ARP producer remain required. Dropping a listener stops
acceptance without closing already accepted streams. `connect` chooses a worker
and invokes native source-port/RSS selection. Multi-queue clients still require
`XdpApp::tcp_active_open_rss`; a bridge cannot bypass native placement guards.
Native accept errors, including socket-capacity `OutOfMemory`, terminate that
listener on every worker and are returned on subsequent accepts. There is no
automatic retry; callers can drop/recreate the listener after native cleanup.
Already delivered streams remain independent. A connection reset during handoff
is returned as a connection-specific accept error without stopping the listener
or worker.

Each stream has two bounded 16 KiB byte buffers and 4 KiB relay chunks. Writes
accept at most 4 KiB per call, then apply backpressure. Command and accept queues
have 16 entries; one flush/close control is outstanding per stream. Native
socket/backlog limits still apply. A cancelled pending flush retains its receipt
and is completed before subsequent writes; a requested close cannot be undone
by cancelling its future.
Flush waits for native TCP acknowledgment of all preceding bytes. Close flushes
and sends write-half FIN, preserving incoming responses. Drop cancels the relay;
normal peer EOF is distinct from worker failure, including with a full RX buffer.
Setup cancellation rolls back sockets/listeners through normal native cleanup.

This adds buffer copies, local relay tasks, and cross-thread synchronization.
Prefer native sockets with `http-local` when applications can stay on workers.
Standard tonic transport wrappers are available through the optional
[tonic bridge](#standard-tonic-transport-bridge). Quinn adapters are not included.
Worker-local HTTP pooling and OpenSSL TLS are available separately through `xdp-net-http`.

### UDP bridge for external runtimes

The same `XdpBridge` worker loop serves a DPDK-style `bind_udp(port, options)`
factory and `Send + Sync` `BridgeUdpSocket` handles. There is no separate worker
registry or reactor. Run XdpApp in the background, use sockets on the user's
multithreaded runtime, then drop that runtime before stopping/joining XdpApp.

```rust,ignore
use std::sync::Arc;
use xdp_net::{bridge::XdpBridge, udp::UdpOptions};

// On the user's Tokio runtime, after starting XdpApp with bridge.run(worker):
let socket = Arc::new(bridge.bind_udp(9000, UdpOptions::default()).await?);
let mut buffer = [0; 1472];
let (length, peer) = socket.recv_from(&mut buffer).await?;
socket.send_to(&buffer[..length], peer).await?;
```

`recv_from` returns a source `SocketAddrV4`; `recv_from_with_meta` additionally
preserves native source/local-destination metadata. Zero-length datagrams remain
valid and a short application buffer consumes the packet with `InvalidData`.
Async receive cancellation preserves packets not yet returned. Concurrent
receivers serialize through an async mutex; send/receive may run concurrently.

Each direction has a 16-entry bounded queue with payloads capped at the 1472-byte
MTU, plus one pending native send and a receive scratch buffer. Senders reserve
space before copying payloads, and async success means a full native local
enqueue, not merely accepting a bridge command or proving network delivery.
Cancelled sends still waiting in the relay are skipped; cancellation racing a
worker's enqueue attempt can still send the packet and cannot retract a native
enqueue. Native invalid-destination, MTU/TX-capacity and worker errors
are returned explicitly. RX queue saturation drops/counts that packet and never
blocks native TX. `statistics().rx_dropped` counts bridge-only losses, not native
smoltcp or AF_XDP loss.

`connect_udp(peer, options)` creates a fixed-peer ephemeral socket with `send`
and `recv` conveniences. It retains native peer filtering, rejects other send
destinations, and uses independent UDP RSS/port allocation for multi-queue clients.
TCP RSS cannot enable UDP clients. Unlike DPDK's peer-remembering bridge mode,
there is no mutable reconnect operation that bypasses XDP's placement policy.
Ordinary `bind_udp` still requires a single-queue stack, even with UDP RSS.
Merged multi-queue UDP services, try/poll APIs, flush and automatic retransmission
are not included. Drop cancels the relay and releases the native UDP port without
a TCP hold; pending operations report worker failure, never an empty packet.

### Single-queue UDP

[UdpSocket](../crates/xdp-net/src/udp.rs) wraps a worker-local smoltcp socket,
matching native DPDK's datagram operations without its thread-safe bridge:

```rust
use xdp_net::udp::{MAX_DATAGRAM_SIZE, UdpOptions, UdpSocket};

let mut socket = UdpSocket::bind(&worker.reactor, 9000, UdpOptions::default())?;
let mut buffer = [0; MAX_DATAGRAM_SIZE];
let (length, metadata) = socket.recv_from(&mut buffer).await?;
let smoltcp::wire::IpAddress::Ipv4(source) = metadata.endpoint.addr;
socket.send_to(
    &buffer[..length],
    std::net::SocketAddrV4::new(source, metadata.endpoint.port),
).await?;
```

Bind uses the reactor's first IPv4 address; port `0` allocates an ephemeral UDP
port. Duplicate UDP binds are rejected within a reactor, while TCP may use the
same numeric port. Both protocols share the 128-socket limit. `UdpOptions`
separately bounds RX/TX metadata slots (1..=1024) and payload bytes
(1..=1048576 per direction); defaults are 16 packets and 23552 bytes each.

`send_to` enqueues a whole datagram locally, not a delivery acknowledgment.
Empty datagrams are valid. Sends larger than 1472 bytes (untagged 1500-byte
IPv4 MTU) or total TX capacity fail immediately. Async sends wait on temporary
TX pressure; `try_send_to` returns `WouldBlock`. `recv_from` returns sender and
local-destination metadata; a short application buffer consumes the datagram
and returns `InvalidData`, never a successful partial receive. A zero-length
receive is an empty datagram, not EOF. `try_recv_from` and poll variants are
also available. Cancelled pending sends enqueue nothing; cancelled receives
preserve matching datagrams.

Operations require exclusive mutable access; sockets remain `!Send`/`!Sync`.
The existing reactor, dynamic ARP, and optional gateway handle packet delivery.
Use application receive deadlines: UDP does not retry lost datagrams or
provide TCP-style connection failures. RX overflow loses datagrams without
failing the reactor; current AF_XDP statistics are not per-socket overflow counts.
Reactor failure/shutdown wakes pending operations with `BrokenPipe`.
`close`/drop immediately discard queued datagrams and release the port, with no
TIME_WAIT hold. There is no flush or graceful delivery guarantee, matching the
native DPDK API; finish application-level exchanges before dropping the socket.

ARP-sharing multi-queue reactors reject ordinary `bind` before allocation,
including fixed-port and ephemeral clients, even with TCP RSS configured.
Fixed-peer clients instead use `connect` with a UDP-specific RSS policy.
Fragmentation, multicast/broadcast sends, cross-thread bridges, and QUIC remain
separate work.

### Connected UDP and RSS-aware clients

Associate one peer and allocate an exclusive ephemeral UDP port:

```rust
let mut socket = UdpSocket::connect(
    &worker.reactor, "192.0.2.1:9001".parse()?, UdpOptions::default(),
)?;
socket.send(b"request").await?;
let length = socket.recv(&mut buffer).await?;
```

`connect` is synchronous and performs no handshake or packet transmission.
`peer_addr`, async/try/poll `send` and `recv` are available. The original
`send_to`/`recv_from` methods also work, but a connected socket rejects other
send destinations and filters receives by both peer IP and port. Filtering
discards foreign datagrams before checking application-buffer truncation, in
bounded batches that yield when more queued packets remain. Cancelling a
pending receive preserves matching datagrams; foreign packets may already have
been discarded. Peer filtering is not authentication.

For multi-queue clients, opt in independently of TCP:

```rust
let rss = xdp_net::udp::RssConfig::query("dedicated0")?;
let app = XdpApp::new("dedicated0", "192.0.2.2/24".parse()?)
    .queues([0, 1]).mode(XdpMode::Native).udp_client_rss(rss);
```

TCP and UDP RSS policies are distinct types sharing the same implementation.
The UDP query checks the enabled IPv4 **UDP** full-tuple fields, not TCP fields.
Missing settings fail explicitly; query success is not physical-placement
verification. Externally verified parameters remain supported for deterministic
steering. Settings and overriding flow rules must stay stable for socket
lifetimes, and network ARP must enter the configured producer queue.

The runner shares separate TCP/UDP registries. UDP clients atomically reserve
only free ports whose remote-to-local tuple maps to their worker, using the
destination-selected source address and actual RETA entries. Fixed UDP service
ports are excluded, while TCP may use the same numeric port independently.
Close/drop release UDP reservations immediately with no TCP hold-down.
Low-level groups share `udp::PortRegistry` through
`Reactor::new_with_port_registries(...).with_udp_rss(rss)?`.

This enables fixed-peer clients only: unrestricted multi-queue `bind` remains
guarded and connected sockets cannot change peers. UDP still provides local
enqueue, not delivery acknowledgment; use application receive deadlines.
See [RSS.md](RSS.md#fixed-peer-udp-clients) for the shared machinery,
protocol-specific query, ownership, and evidence.

### Opt-in multi-queue UDP servers

Inside each `XdpApp` callback, opt in with a fixed, nonzero service port:

```rust
let mut socket = UdpSocket::bind_server(&worker.reactor, 9000, UdpOptions::default())?;
```

Bind the same service port on every receiving worker. Preconfigure stable
UDP flow steering and all network ARP to the selected producer before clients start;
neither this API nor `XdpApp` configures the NIC or installs flow rules.
Process each flow and reply from the socket/worker that received the request.
`send_to` retains DPDK-style datagram semantics: the reply-ownership contract
is documented, not enforced with a reply token. Arbitrary outbound destinations
are not receive-placement safe; this opt-in does not enable general UDP clients.
TCP RSS query success is not evidence of UDP placement. RSS-aware fixed-peer
clients use the separate `connect`/`udp_client_rss` path above.

Sockets, buffers, smoltcp state, and futures remain worker-local. Duplicate
UDP binds on one worker fail, while distinct workers can share the service port;
TCP can use the same numeric port independently. Existing ARP fan-out, gateway
routes, reactor limits, and group cleanup are reused without packet forwarding
or shared UDP state. RX inbox saturation drops datagrams without stopping other
workers; missing datagrams are not retransmitted by UDP.

Two-queue native-XDP/copy-mode veth tests verify four concurrent Linux flows,
two per worker, each exchanging more than 1 MiB with exact boundaries and
payloads. Routed peers use the gateway MAC while retaining the remote IP.
Pressure tests hold one worker's one-slot UDP receive inbox while both reactors
continue: two excess datagrams are lost, the other worker completes 1 MiB, and
the held worker then drains and resumes delivery. These tests establish explicit
virtual steering, not physical-NIC UDP RSS or production performance.

### Gateway routing

Configure an optional on-link IPv4 default gateway for off-subnet peers:

```rust
let app = XdpApp::new("dedicated0", "192.0.2.2/24".parse()?)
    .gateway("192.0.2.1".parse()?);
```

The gateway must be a unicast, non-loopback address in the configured subnet,
distinct from the service address and not a subnet network/broadcast address.
Both addresses of a `/31` link are usable. Invalid gateways fail before device
opening. Without a gateway, the existing directly connected behavior is unchanged.

Every worker gets the same smoltcp default route and retains its own neighbor
cache. Off-subnet packets keep the remote IP destination but use the gateway's
Ethernet address, learned through normal ARP and producer fan-out. RSS still
hashes the remote TCP/IP tuple, not the gateway IP. Multi-queue TCP clients still
require a verified RSS policy; configuring a route does not establish placement
for TCP or UDP.
Only userspace routing changes: no Linux routes, forwarding settings, or NIC
configuration are modified. The peer network needs a return route to the service
subnet. Low-level callers can configure `Interface::routes_mut()` before creating
their reactor.

### RSS-aware clients

Opt-in RSS-aware allocation combines shared port reservations with reverse-tuple
queue placement before sending a SYN. See the dedicated
[RSS-aware TCP active-open design](RSS.md) for usage, port ownership and
cleanup, Linux query requirements, deployment safety, test evidence, and the
F-Stack comparison. Physical-NIC reply placement still requires independent
verification; no NIC settings are changed by the library.

## Minimal TCP echo example

[tcp_echo.rs](../crates/xdp-net/examples/tcp_echo.rs) shows the lower-level API without
`XdpApp`, Clap, worker threads, or signal handling. It directly configures
`XdpDevice` and smoltcp, then drives the reactor and one echo connection together
on a current-thread Tokio runtime. It exits after client EOF and socket cleanup.

```sh
cargo build -p xdp-net --example tcp_echo --locked --jobs 1
sudo -A target/debug/examples/tcp_echo server0
```

This example needs no optional `xdp-net/tokio` runner feature; Tokio is an
example dev dependency. It uses queue 0, generic XDP/copy mode, and the fixed
userspace address `192.0.2.2/24`, port 8000. Use a dedicated interface, never
the host uplink, and do not assign the service IP to Linux. From a directly
connected Linux peer at `192.0.2.1/24`:

```sh
printf 'hello\n' | nc -N 192.0.2.2 8000
```

For veth, disable TX checksum, TSO, GSO, and GRO offloads on both endpoints.

## Configurable TCP echo server

[tcp_echo_server.rs](../crates/xdp-net/examples/tcp_echo_server.rs) uses Clap for its interface,
queue IDs, XDP mode, IPv4 CIDR, optional gateway, and TCP port. It serves concurrent connections
until Ctrl+C or SIGTERM, with one owning thread, current-thread Tokio runtime,
reactor, and listener per queue. Each uses the same service MAC/IP/port;
streams stay thread-local.

```sh
cargo build -p xdp-net --example tcp_echo_server --features tokio --locked --jobs 1
target/debug/examples/tcp_echo_server --help

# Default: queue 0, generic XDP, 192.0.2.2/24, port 8000.
sudo -A target/debug/examples/tcp_echo_server server0

# Alternatively, use two queues with native XDP and an explicit address/port.
sudo -A target/debug/examples/tcp_echo_server server0 \
  --queues 0,1 --mode native --address 192.0.2.2/24 --port 8000

# Optional default gateway for peers outside the configured subnet.
sudo -A target/debug/examples/tcp_echo_server server0 --gateway 192.0.2.1

# Wait immediately when idle, or after a burst of idle polls (default 64).
sudo -A target/debug/examples/tcp_echo_server server0 --poll-mode interrupt
sudo -A target/debug/examples/tcp_echo_server server0 --poll-mode adaptive --idle-poll-threshold 32
```

Use a **dedicated** interface in place of `server0`, never the host's uplink.
The example reads its MAC and assigns the service address only in smoltcp; do
not assign it to Linux. Peers must be directly connected unless an on-link
`--gateway` is supplied. With the default address/port, a peer using `192.0.2.1/24`
can connect:

```sh
printf 'hello\n' | nc -N 192.0.2.2 8000
```

For veth, disable TX checksum, TSO, GSO, and GRO offloads on both test endpoints,
as the integration harness does. Both XDP modes force AF_XDP copy mode; neither
falls back to the other.

For multiple queues, IDs must be unique and include queue 0. Preconfigure stable
per-flow steering/RSS and **all network ARP to queue 0**; the example does not
install steering rules or infer the NIC's RSS policy. Use native mode for the
verified multi-queue veth setup. Queue 0 distributes replies over the existing
bounded SPSC rings. See the [multi-queue design](MultiQueue.md) and
[ARP design](ARP.md) for the required deployment contract.

Each worker permits up to 32 echo tasks with an eight-socket listener backlog,
bounded by active/closing socket capacity. Normal client EOF closes the echoed
write half. On server shutdown, remaining tasks are explicitly cancelled,
connections are aborted, TX is drained, and workers are joined; it is not a
graceful application-drain protocol. The runner handles worker/ARP lifetime and
startup rollback; the example keeps only CLI parsing, process signal handling,
and echo logic. Each callback announces its listener's readiness.

## Passive ARP queue observer

[arp_rx_queues.rs](../crates/xdp-net/examples/arp_rx_queues.rs) observes the kernel's
recorded RX queue for inbound ARP, without attaching XDP, changing steering, or
sending packets:

```sh
cargo build -p xdp-net --example arp_rx_queues --locked --jobs 1
sudo -A target/debug/examples/arp_rx_queues 15 eth0 ens1
```

Replace interface names as needed. Socket-local filters exclude outgoing ARP;
`Unrecorded` means missing queue metadata, **not queue zero**. No traffic,
unavailable queue metadata, or capture loss cannot establish placement.
This observes the skb receive path, not packets consumed earlier by native XDP.
See the [ARP design](ARP.md#observing-queue-placement) for limitations.

## Build once, run the archive

Run these commands as your normal user:

```sh
# Build the Rust runner and create target/network-tests.tar.zst.
cargo run --package xtask --locked --jobs 1 -- archive

# Execute the archived tests without rebuilding anything.
target/debug/xtask run
```

The archive is the stable-named deliverable: it contains the integration-test
executable, nextest metadata, and associated build artifacts. Re-run it without
Cargo or rustc by invoking the already-built `xtask` binary. Rebuild the archive
after changing test/library code; `run` deliberately does not rebuild or refresh it.

`xtask run` checks only whether it is already root: if so it runs directly;
otherwise it uses `sudo -A` for the archive supervisor and nextest, never
for Cargo. Missing tools or kernel capabilities fail the affected tests with
their normal diagnostics; there is no separate requirements preflight.
Nextest runs integration tests serially using
[the integration profile](../.config/nextest.toml), with no retries.
The `networking` target requires the explicit `integration` Cargo feature,
which archive creation enables. Ordinary `cargo test` runs only unprivileged
tests; the privileged cases have no `#[ignore]` markers.

The integration feature also enables `xdp-net/test-util` for
`ReactorHandle::advance_stack_time`. This advances only the owning reactor's
smoltcp timestamps, including TCP timers; it does not flush neighbor caches or
change system time. Cleanup deadlines and port reuse holds still use real
monotonic time. Do not enable this test utility in deployed applications.
`ReactorHandle::set_arp_copies_paused` additionally allows saturation tests to
hold only a consumer's copied ARP ingress while its network ingress,
TCP, and timers continue running.

Filter and list cases using nextest filtersets:

```sh
target/debug/xtask run --list
target/debug/xtask run 'test(raw::)'
target/debug/xtask run 'test(multi_queue::)'
target/debug/xtask run 'test(arp::)'
target/debug/xtask run 'test(async_tcp::)'
target/debug/xtask run 'test(udp::)'
target/debug/xtask run 'test(cancelled) or test(reset)'
```

Listing does not require sudo. A run matching no tests fails rather than
reporting success.

### Machine-wide test snapshot

On a dedicated Linux test host, an administrator can approve **one fixed
build** for repeated runs. The tests still need root at runtime to create
namespaces, configure veths and load XDP programs. This is not required by CI
and does not change `xtask run`.

1. From a trusted, reviewed checkout, build the archive **without sudo**.
   Use an explicit build directory if a parent workspace overrides Cargo's
   target directory.

   ```sh
   CARGO_TARGET_DIR="$PWD/target" cargo run -p xtask --locked -j 1 -- archive
   ```

2. Have an administrator verify the installer, binaries, archive and profile
   before running the [installer](../xtask/install-snapshot.sh). They will run
   as root; do not install from an untrusted build or a shared writable checkout.

   ```sh
   sudo -A /bin/sh xtask/install-snapshot.sh "$PWD/target/debug/xtask" "$(command -v cargo-nextest)"
   ```

   This copies the runner, nextest, archive, workspace manifest and profile
   into a new root-owned directory under `/usr/local/libexec/xdp-net-tests`.
   It lists the tests before switching `current`. Inspect `current/tests.txt`
   and `current/SHA256SUMS`. The installer does not change sudo policy.

3. To permit passwordless execution, an administrator can use
   `sudo -A visudo -f /etc/sudoers.d/xdp-net-tests` to authorize a specific
   account (replace `testuser`). The filtered command requires sudo 1.9.10+
   for argument regex support. Validate the policy with `sudo -A visudo -c`.

   ```sudoers
   testuser ALL=(root) NOPASSWD:NOSETENV: /usr/local/libexec/xdp-net-tests/current/xtask --snapshot, /usr/local/libexec/xdp-net-tests/current/xtask ^--snapshot [A-Za-z0-9_\:]+$
   ```

   Never grant passwordless access to a checkout, Cargo, unrestricted
   `xtask`, `--execute`, or nextest. The restricted entry point clears the
   environment, remaps the workspace to the installed directory, and accepts
   only an optional test-name substring, not arbitrary paths or expressions.

4. Run the approved suite or a subset from the normal account:

   ```sh
   target/debug/xtask run-installed
   target/debug/xtask run-installed arp::
   target/debug/xtask run-installed multi_queue::socket_lifecycle
   ```

   These commands still invoke sudo, but the rule above removes the password
   prompt. They never rebuild or run a local archive. The same timeout and
   per-run namespace cleanup apply. To approve changed code, repeat steps 1
   and 2; existing runs retain their original snapshot. Retire old generations
   only after their runs exit. To revoke access, remove the rule with `visudo`.

### Native nextest commands

The archive can also be created or inspected without the convenience runner:

```sh
cargo nextest archive -p xdp-net-test --test networking --features integration --locked \
  --build-jobs 1 --archive-file target/network-tests.tar.zst
cargo nextest list --archive-file target/network-tests.tar.zst
```

The underlying execution command is:

```sh
sudo -A /absolute/path/to/cargo-nextest nextest run \
  --archive-file target/network-tests.tar.zst \
  --profile integration --no-tests fail
```

Use the supervised `xtask run` normally: it additionally removes run-owned
namespaces after interrupted or terminated test processes, whose Rust
destructors cannot run. Native nextest execution has only ordinary RAII
cleanup; it can require manual namespace cleanup
after process termination.

Nextest itself must be installed when running an archive, but Cargo is not
required for archive execution. For another compatible machine, transfer the
archive, nextest, and the same project sources, install native runtime/network
prerequisites, and use nextest's `--workspace-remap` if the checkout moved.
Archives are platform-specific, not universally portable executables.

## What the tests verify

All networking cases are defined in
[the Rust integration target](../crates/xdp-net-test/tests/networking/main.rs).
Per-case [RAII helpers](../crates/xdp-net-test/src/lib.rs) create fresh
namespaces and a veth pair. Raw cases use one namespace; TCP cases use an
independent Linux kernel peer:

```text
Linux TCP/IP, 192.0.2.1/24 <-- veth --> XdpDevice + smoltcp, 192.0.2.2/24
```

The server IP is never assigned to the kernel. Server code runs on a dedicated
Rust thread inside its namespace, not as an external diagnostic process.
The test thread enters the client namespace and restores its original
namespace on cleanup.

### UDP: 12 cases

- Interrupt and adaptive workers use less than half a core during a 150 ms
  idle interval, follow the selected round threshold, and repeatedly wake
  on AF_XDP readiness and application sends between quiet periods.

- Independent Linux/XDP request/echo exchanges preserve empty, odd-sized, and
  maximum-size datagrams, source/local-destination metadata, and more than
  1 MiB of exact payload. TCP and UDP bind the same numeric port.
- An ephemeral-port XDP client exchanges the same datagrams with an off-subnet
  Linux peer through the optional gateway; capture proves gateway ARP,
  Ethernet next-hop delivery, remote IP retention, and UDP lengths/checksums.
- Both multi-queue workers reject ordinary UDP binds without allocating sockets
  or preventing existing TCP listeners.
- Explicit servers on both workers bind one shared UDP/TCP numeric service port.
  Four simultaneous Linux flows, two per worker, each echo more than 1 MiB;
  source-port ownership, per-flow order/boundaries, distinct owning threads,
  timers, exact TC counters, and queue-zero ARP sharing are checked.
- The same four-flow service works for off-subnet peers behind the isolated
  gateway, with wire checks for gateway ARP and routed IP/MAC destinations.
- A held one-slot receive inbox drops two excess datagrams while its reactor
  advances and queue one echoes 1 MiB. After draining the first retained packet,
  queue zero receives/echoes a new packet and both workers shut down normally.
- A connected single-queue client works without an RSS policy and exchanges
  more than 1 MiB with an independent Linux peer.
- Eight connected RSS-aware clients, four per worker, each exchange more than
  1 MiB in on-link and routed cases. Independent reverse-tuple rules and exact
  per-port counters match Linux-observed ports to their workers; service-port
  exclusions, bounded allocation, timers, ARP sharing, and teardown are checked.
  The routed UDP fixture explicitly distinguishes remote and gateway hashing.
- A UDP-specific Linux RSS query rejects unreported veth settings without
  attaching XDP.

All cases use the application runner's bounded socket, frame, descriptor, and
device cleanup checks. TCP and UDP share one protocol-aware test steering helper.

Unprivileged UDP tests additionally cover TX backpressure and wraparound-padding
reclamation wakeups without idle spinning, cancellation,
truncation, RX overflow/recovery, MTU/capacity errors, exclusive binding,
allocation rollback, socket limits, port release, and failure/shutdown wakeups.
Connected tests also cover exact peer IP/port filtering before truncation,
bounded-filter continuation, peer-restricted sends, destination-aware source
selection, cross-worker exclusive UDP reservations, and TCP/UDP policy isolation.

### TCP/UDP bridge: 7 cases

- A listener on both queues serves two simultaneous exact 1 MiB Linux flows
  through `Send` handles on an external two-thread Tokio runtime. Accepted
  streams survive listener drop and retain source/worker ownership.
- Four RSS-aware outbound clients, two per worker, exchange 1 MiB each with
  Linux. Independent reverse-tuple rules and counters verify source-port/queue
  placement; response reads continue after local write-half close.
- Live traffic precedes shutdown with pending stream reads and listener accepts.
  Both report worker loss, not EOF, and the runner verifies full cleanup and no
  remaining XDP attachment.
- Single-queue UDP request/echo preserves empty/odd/maximum datagrams, metadata,
  and more than 1 MiB of payload on an external Tokio task. TCP/UDP bind the same
  numeric port independently.
- Four fixed-peer UDP clients, two per worker, exchange more than 1 MiB each
  with on-link and routed Linux peers. Independent UDP reverse rules verify
  port/worker ownership; capture validates gateway ARP and remote-IP/gateway-MAC
  delivery. Ordinary multi-queue binds stay guarded.
- Pending UDP bridge receives wake with worker failure after verified live
  traffic, not an empty packet, and leave no socket/frame/device resources.

`with_app` first launches XdpApp on a background thread. Its controller then runs
the user's multithreaded Tokio runtime while Linux peers run on separate threads.
Successful server/client cases drop that runtime before requesting XdpApp shutdown.
Unexpected backend shutdown cancels external work so test failure cannot leave
its startup wait hanging. The worker-shutdown case intentionally retains
external futures across backend shutdown to verify their failure wakeups.

Unprivileged bridge tests verify bounded partial writes/backpressure, cancelled
flush receipts, native-ack flush/half-close, cancellation errors versus EOF,
reactor failure with a full receive buffer, and cancelled-setup socket cleanup.
Real native TCP reset-before-handoff tests require the same worker/listener to
serve another connection. Socket exhaustion tests require terminal OOM on all
listener workers after capacity is freed, while delivered streams still carry data.
UDP unit tests cover native enqueue receipts/TX pressure, simultaneous RX progress,
cancelled sends/receives, truncation consumption, exact bridge overflow counts,
native metadata, fixed-peer filtering, setup guards, port release, and concurrent
receive failure wakeups.

### General application runner: 16 cases

- Server callbacks with a completed queue-zero application while its reactor
  still serves ARP needed by queue one's exact 1 MiB echo in busy and
  interrupt modes.
- An interrupt-mode active open wakes an idle worker and reaches the TCP
  timeout with replies blocked but ARP enabled.
- A single-queue client callback actively connects to Linux and echoes 1 MiB.
- An optional default gateway preserves direct on-link delivery even when the
  configured gateway is absent.
- Off-subnet Linux peers behind an isolated forwarding router exchange exactly
  1 MiB per worker, in single-queue and two-worker RSS configurations. Capture
  proves gateway ARP and Ethernet delivery while retaining the remote IP;
  independent reply rules/counters prove both workers receive routed traffic.
- On-link and gateway neighbor expiry/re-resolution use the same persistent
  connection on each worker: initial and cached 1 MiB exchanges, then a
  61-second stack-clock advance and another exact 1 MiB exchange. Workers expire
  separately, with ARP fan-out drained before the next advance. Capture proves
  fresh requests and queue one relearns through queue zero without long sleeps.
- Eight simultaneous RSS-selected clients, four per worker, each exchange an
  exact 1 MiB with Linux through independently calculated, preinstalled TC reply
  rules. Source ports are distinct and actual rule counters prove both queues.
- A read-only RSS query rejects unreported veth settings without attaching XDP.
- Explicit shutdown cancels pending callbacks and unjoined local tasks.
- Normal completion cancels a permanently pending local task holding a UDP socket,
  then verifies complete socket/frame cleanup and no remaining attachment.
- Startup rollback prevents every callback if the first or a later queue cannot bind.
- Errors and panics in either callback stop all workers and retain the queue/cause.
- A Linux-peer controller panic after traffic on both queues still stops and
  joins the application through the shared `Network::with_app` helper.

### Raw packets: 1 case

- Bidirectional pressure and 10,000 frames per direction: 2,500 each of 60,
  128, 512, and 1514 bytes. Verify all bytes, per-run identifiers, sequences,
  duplicates, and final ownership accounting.
- Exhaust 32-frame RX/TX pools with 16-entry rings, pause receiver
  consumption, then recover without premature reuse or kernel drops.

The loss-free duplex phase uses an eight-frame outstanding window; pressure
tests do not send beyond RX capacity. These are not arbitrary-overload
loss-free guarantees.

### Multi-queue raw packets and workers: 4 cases

- Two explicit RX queues on an isolated veth, each with a separate AF_XDP socket
  and UMEM, using native veth XDP and forced copy mode.
- Linux-peer `multiq`/`skbedit queue_mapping` steering, with readback and exact
  filter-counter deltas. Verify 10,000 frames per queue across all four sizes,
  exact replies, TX completions, and final ownership; then swap the tagged
  streams between queues and verify delivery changes.
- Reuse the same attached program across both sockets. Close the original
  socket, verify the survivor still transfers, reopen the queue, and test the
  other teardown order. The final socket must leave no XDP attachment.
- Reject unavailable/duplicate queues and a conflicting requested XDP mode
  without breaking the remaining sockets.

Two cases poll both sockets on one thread. Two additional cases
construct and drive each socket/UMEM on its own worker, verify 10,000 exact
frames per worker, and exercise acknowledged pause/resume with queued RX:
one worker completes 10,000 transfers while the paused worker consumes none,
then the paused queue recovers. Reports include thread identity, polling rounds,
packet counters, and frame ownership.

Lifecycle behavior is covered through the public runner cases above rather than
a second set of TCP-worker fault commands.
Control/join deadlines are bounded; a stuck thread aborts the test process for
supervisor cleanup rather than detaching a live namespace owner. Kernel XSK
pool release is deferred, so immediate same-interface rebind is not guaranteed.

These raw cases remain separate from the TCP cases below. Physical-NIC RSS
and performance scaling remain unverified.

### Multi-queue passive TCP: 2 cases

- Two owning threads create separate smoltcp interfaces, reactors, and listeners
  for the same `192.0.2.2:8000`, with thread-local streams and no shared stack lock.
- Eight concurrent Linux connections, four per queue, each echo exactly 1 MiB
  through 4 KiB socket buffers. Stable source-tuple steering and per-worker
  tuple checks and exact per-flow bytes prove ownership; capture checks Ethernet
  and checksums. This case uses the public `XdpApp` runner.
- ARP replies deliberately enter queue zero while worker one needs resolution.
  Queue zero distributes replies through preallocated lock-free SPSC rings
  into each other stack's normal receive path.
- Pausing one TCP worker leaves the other worker's established transfer and timer
  progressing; resuming recovers the queued payload and orderly EOF.

Only the reactor-pause case retains a low-level TCP fixture, with one connection
per queue and acknowledged pause/resume/snapshots. Ordinary workloads and
startup/error/panic cases no longer use a second general TCP worker runner.

### Multi-queue ARP: 6 cases

The [ARP-focused cases](../crates/xdp-net-test/tests/networking/arp.rs) verify:

- A full 16-reply ARP inbox drops/counts copies without stopping either reactor.
  Queue zero continues an exact 1 MiB transfer; queue one retries discovery after
  its required reply is dropped, learns a later reply, and transfers another
  exact 1 MiB. The isolated Linux peer leaves ARP replies to the controlled raw
  peer, so recovery depends on a fresh wire request rather than a queued reply.
- With default ARP settings, a real ARP request steered to queue one fails
  `XdpApp` with the cause preserved through cleanup. With `ArpQueue::Last`,
  a reply on queue one is copied to queue zero.
- Four TCP/UDP cases drop either actual ARP ring endpoint while both workers
  retain established flows after exact echoes. Pending receive I/O on the
  detecting worker wakes with `BrokenPipe` and the queue-specific cause. Both
  callbacks stop, sockets and queued TX are reclaimed, frame/descriptor checks
  pass, and no XDP attachment remains within a three-second fault deadline.

Unprivileged tests cover queue-zero membership, ordered multi-consumer delivery,
counted ARP overflow/recovery, fatal disconnection, unexpected-queue ARP, and normal-stack
validation, learning, expiry, and re-learning using controlled time. Each
consumer's inbox holds 16 fixed 42-byte replies; a reactor round handles
at most eight copied replies. The producer has no copy inbox. The ARP transport's
lock-free guarantee excludes test lifecycle/control channels and executor/kernel
operations. Capture uses a read-back-verified, bounded 32 MiB receive buffer
and drains queued packets before checking for capture loss.
Full inboxes drop only that destination's copy and increment `ArpStats::overflow`;
other consumers and the producer continue. Missing neighbors retry discovery,
subject to socket timeouts; no persistent cache snapshot or retry queue is added.
Disconnection and wrong-queue ARP still fail the group explicitly.

Raw-worker controls and the narrow TCP-pause fixture remain test support; normal
multi-queue TCP tests now exercise the public optional `XdpApp` runner.
Multi-queue active opens use opt-in RSS-aware port selection, verified against
explicit deterministic veth reply rules. Without a placement policy,
ARP-sharing reactors still reject `connect`.
Neighbor expiry, transient ARP overflow recovery, and fatal disconnection with
live TCP/UDP flows are verified. Active-open failure under traffic, readiness/map
publication ownership, and physical RSS remain.

### Async TCP: 16 cases

The futures-io TCP sockets run alongside their reactor on Tokio LocalSet:

- Dynamic ARP resolution and exact ICMP echo.
- Short/near-MTU payloads and an exact 1 MiB echo through 4 KiB socket buffers.
- 100 sequential connections and eight concurrent Linux clients.
- Paused-reader flow control with an observed zero TCP window and recovery.
- Graceful EOF, reset, and reconnect.
- Actual 40 ms client-egress delay, verified with qdisc counters and timing.
- Dropped client ACKs with nonzero qdisc drops and captured smoltcp
  retransmission, followed by exact-once delivery.
- Exactly two dropped final ACKs, followed by restored delivery, require at
  least three captured FIN transmissions, continued unrelated TCP traffic,
  and complete socket/frame reclamation without a reactor failure.
- Active TCP open to a Linux echo server with another exact 1 MiB transfer.
- A two-second smoltcp connection timeout with TCP replies blocked and ARP
  still enabled.

- Partial writes and a 1 MiB response sent only after the Linux peer observes
  write-half EOF.
- Cancellation and reclamation of 32 pending connects under a TCP blackhole.
- A cancelled pending read followed by a successful exact read.
- Reactor shutdown waking a pending accept.
- TCP progress during unrelated ingress, with a Tokio heartbeat that must
  progress without any observed scheduling gap reaching 500 ms.

### HTTP/1.1, HTTP/2, axum, pooling, and TLS: 14 cases

The public `xdp-net-http` APIs delegate to published `http-local` on the reactor's
LocalSet. For HTTP/1.1 server tests, the independent
Linux client uses standard-library TCP sockets and checks HTTP framing,
status, and exact response bodies:

- Multiple requests on one keep-alive connection, including an empty body
  and a 1 MiB request/response through 4 KiB TCP buffers.
- A paused client reader with captured zero-window flow control, then exact
  recovery. The final request half-closes the client's write side before
  reading the response and verifies the server's closing EOF.
- Eight concurrent clients, each receiving its exact 64 KiB response.
- An axum POST route with keep-alive, empty and 1 MiB bodies, half-close, and
  captured backpressure. A separate HTTP shutdown signal arrives while its
  handler is waiting; the server must drain the exact response and reclaim its
  native sockets before the XdpApp callback returns.
- A native HTTP/1.1 client makes persistent and one-shot requests to a
  standard-library Linux server. The peer verifies exact path/query, Host,
  framing, and empty/1 MiB bodies; receive pressure is captured. Unsupported
  HTTPS and invalid TCP options fail explicitly without allocating sockets.
- A native HTTP/2 client sends two concurrent streaming `!Send` bodies over one
  connection to an independent Linux Hyper server. A barrier requires both
  requests to arrive before either response completes. Cancelling a third
  in-flight stream is observed by the Linux server without stopping other streams.
- An axum HTTP/2 server streams two exact responses to an independent Linux
  Hyper client over one connection, then drains and reclaims native sockets.
- Three pool cases verify HTTP/1 reuse, unread-body exclusivity, per-origin idle
  limits, disabled caching, no cross-origin eviction, closed-connection removal,
  immediate native socket-cap errors, no replay after a server-observed failure,
  and actual idle expiry. Clear/drop preserve
  active bodies. Concurrent first HTTP/2 requests must share one Linux-observed
  source port; idle expiry and stream cancellation must not disrupt other streams.
  An early response completes before its gated upload; that upload remains active
  for idle expiry and completes even after clear/drop.
- Five OpenSSL cases verify HTTPS pooling and HTTP/2 ALPN/multiplexing against
  Linux peers; untrusted certificates, wrong names, and absent h2 ALPN fail
  explicitly. Cancelling a stalled handshake reclaims its native socket.
  The TLS server isolates malformed/stalled peers while serving both HTTP
  protocols, and HTTP shutdown cancels pending handshakes. An ACK-drop fixture
  proves public TLS flush waits for ciphertext acknowledgment and TLS write-half
  close retains readable peer data.

The two original plain HTTP cases retain the async heartbeat. All fourteen verify zero
remaining sockets and final frame ownership. They do not establish multi-queue
framework support or tonic.

### Worker-local gRPC: 4 cases

The [gRPC cases](../crates/xdp-net-test/tests/networking/tonic.rs) use standard
generated protobuf clients/services. Native clients run against Linux's
`tonic::transport::Server`; native servers run against Linux's
`tonic::transport::Channel`. Both directions also run through explicitly
supplied OpenSSL transports/incoming streams:

- Exact 1 MiB unary and client/server-streaming transfers preserve messages,
  request/response metadata, gRPC status codes, and error trailer metadata.
- Bidirectional replies arrive before request EOF; another unary RPC progresses
  while that stream remains active. The native client retains one TCP socket
  and the Linux server observes exactly one accepted connection.
- Dropping a blocked response stream is observed by the peer's stream drop
  guard; subsequent RPCs succeed on the same connection.
- A separate graceful server signal arrives while a response is gated. The
  server future is polled through shutdown and must remain pending while the
  response gate is closed. Server completion is observed separately from
  socket cleanup; that exact response and its trailers must complete;
  native sockets and frame/TX ownership are reclaimed before callback return.
- TLS peers verify certificate/name, SNI, and `h2` ALPN using the existing
  OpenSSL adapters, not TLS fields or a provider inside the gRPC layer.

These are single-queue functional proofs, not multi-queue gRPC, physical RSS,
or performance evidence.

### Standard tonic bridge: 5 cases

The [bridge cases](../crates/xdp-net-test/tests/networking/tonic.rs) run
standard tonic on a multithreaded application runtime, with a separate
interrupt-mode XDP worker. Clients and servers exchange unary and streaming
RPCs with Linux peers over cleartext and OpenSSL, including cancellation,
metadata, and status. The cleartext server checks both TCP addresses. A
separate shutdown case checks that a terminal accept failure is returned
once rather than repeatedly waking tonic.

The [Rust capture helper](../crates/xdp-net-test/src/capture.rs) checks
Ethernet size limits and IPv4/TCP checksums, and supplies ARP, flow-control,
and retransmission evidence. Capture errors or dropped capture packets fail
the case. Offloads are disabled and read back only on test-owned veths.
Impairment is applied on Linux-client egress because AF_XDP copy-mode TX
bypasses the normal server egress qdisc.

Each successful case verifies TX completion accounting and final RX/TX
ownership; TCP runs additionally require zero remaining sockets. Typed
server reports verify connection and reset counts without stdout matching.
One additional harness case deliberately panics after actual TCP traffic and
verifies RAII server shutdown, namespace restoration, and namespace deletion.

## Safety and deadlines

- Normal errors and panics clean up server threads, capture, qdiscs, and
  namespaces through RAII.
- Nextest terminates a test after two 30-second slow periods, with a
  ten-second grace period. Protocol and command operations also have
  deadlines.
- The supervisor has a 180-second overall run limit and a 45-second kill
  grace, and sweeps only namespaces bearing its unique invocation identifier.
  An unexpected namespace leak makes an otherwise successful run fail.
- Uncatchable supervisor termination or a host crash can still require
  manual removal of the affected `xdp-rust-*` namespaces shown by `ip netns list`.
- Tests never change physical-interface offloads, host routes, or global
  sysctls, and do not mount bpffs.

Generic XDP/copy mode over veth does not establish physical-NIC native XDP,
zero-copy, or DPDK-equivalent performance. If bpffs is not mounted, libxdp
may warn that it is loading a single program without its dispatcher; that is
sufficient for these isolated interfaces.

## Library APIs

`PacketSocket` owns one queue's resources and keeps raw descriptors private.
`PacketSocket::open(interface)` retains queue-zero generic-XDP/copy behavior.
Use `PacketSocket::open_on_queue(interface, queue_id, XdpMode::Native)` to
request a specific queue and native XDP, still in copy mode; `XdpMode::Generic`
explicitly selects generic XDP. Queue/mode errors never fall back silently.
`XdpDevice` provides the same constructors.
`try_send()` returns `false` on bounded backpressure; `progress()` performs
nonblocking queue maintenance. `receive()` returns a borrowed `ReceivedFrame`
that recycles on drop. `transmit()` reserves a writable token and a pending
slot; an unused token returns both, including during unwinding.

`XdpDevice` implements smoltcp's Ethernet `Device` with paired RX/TX tokens,
a 1514-byte Ethernet limit (1500-byte IP MTU), and software checksums.
Paired RX remains queued when no reply buffer is available.

### Queue sizing and statistics

```rust
let app = XdpApp::new("server0", "192.0.2.2/24".parse()?)
    .descriptors(256, 256)
    .frames_per_queue(512, 512);
let queues = app.run_with_stats(|worker| async move { my_application(worker).await })?;
for queue in queues {
    eprintln!("queue {}: drops={}, full={}", queue.queue_id,
              queue.kernel.rx_dropped(), queue.kernel.rx_ring_full());
}
```

The values shown are the defaults. `descriptors(rx, tx)` sizes RX/fill and
TX/completion respectively. Both counts must be nonzero powers of two.
`frames_per_queue(rx, tx)` sizes disjoint pools within each worker's UMEM;
each pool must cover its own ring. Invalid settings fail before opening any
socket. The low-level `PacketSocket` and `XdpDevice` constructors accept
`open_with_config(interface, queue_id, mode, QueueConfig { ... })`.
Ring capacity absorbs bursts independently of the 16-packet ingress budget.
Frame counts are constant-time snapshots; the runner audits frame ownership
at shutdown. `run_with_stats` has the same lifecycle as `run` and returns one
`QueueStats` per worker in configured order after successful cleanup, including
the configuration, reactor counters and final kernel `XdpStatistics`. Counts
cover the entire socket lifetime, not just a measurement window.

For multiple queues, `.arp_queue(ArpQueue::First)` selects queue zero by
default; `Last` selects the largest configured ID and `Index(id)` an explicit
member, independent of list order. This does not configure steering. The
TCP and UDP builders are `tcp_active_open_rss` and `udp_client_rss`; `rss`
and `udp_rss` remain compatible aliases.

### Reactor and sockets

`runtime::Reactor` owns the device/interface and drives completions, refills,
bounded ingress, egress, and timers with cooperative yields. The core library
has no mandatory Tokio dependency; the runner, bridges and Tokio adapter are optional.
Standalone `Reactor::run()` polls continuously even while idle. See
[worker polling](#worker-polling) and [custom executors](#custom-executors) for waiting modes.

Use `TcpListener`/`TcpStream` on one thread. In Tokio, use a current-thread
runtime. If spawning reactor/connection tasks, use `LocalSet` and
`spawn_local`, not `spawn`.
`TcpListener::bind(&handle, port, backlog, options)` creates a bounded backlog;
`accept().await` transfers a connection. `TcpStream::connect()` selects an
unused ephemeral port. Streams implement futures-io traits. For Tokio I/O,
add `tokio-util` with `features = ["compat"]` in the application and adapt
the stream with `FuturesAsyncReadCompatExt::compat()`. The wrapper implements
Tokio read/write traits without changing thread-local ownership.
Tokio `shutdown()` delegates to futures-io `close()`, preserving write-half-close
semantics.

### HTTP application APIs

The separate `xdp-net-http` crate provides HTTP and pooling over caller-supplied
connected futures-I/O, with native TCP convenience adapters over published
`http-local`. Like Hyper-util, the HTTP layer does not implement TLS or DNS:
those belong to the transport connector. There are no redirects or request retries.
Its default feature is `http1`; `http2` adds prior-knowledge cleartext HTTP/2
clients and automatic HTTP/1.1/HTTP/2 servers. `axum` adds Router serving and
includes `http1`, but does not implicitly enable HTTP/2.
`openssl` exposes standalone verified TLS transports and concurrent server
handshake helpers using tokio-openssl, explicitly passed by the application.
It includes HTTP/1.1; select `http2` separately for TLS HTTP/2.
Default/core builds do not depend on OpenSSL. Networking tests enable TLS and
require OpenSSL development/runtime libraries.

From this checkout:

```toml
xdp-net-http = { path = "crates/xdp-net-http", features = ["http2", "axum"] }
axum = { version = "0.8", default-features = false }
```

`XdpHttpClient::new(reactor)` defaults to HTTP/1.1 and native `TcpOptions`.
`with_config` selects TCP options and `HttpVersion`. `connect(SocketAddrV4)`
returns a persistent `http_local::Connection`; its owned response futures allow
HTTP/2 multiplexing. With the default `TcpConnector`, `request(Request)` dials an absolute URI with a literal
IPv4 host and cleartext `http`, defaulting to port 80. HTTP/1 inserts a missing
Host and sends path/query. HTTPS, DNS names, IPv6, user information, and zero or
invalid ports are rejected before native socket allocation. Dialing preserves
the native ephemeral-port/RSS allocator. TCP timeout settings are native stack
settings, not an added HTTP handshake/request deadline.

Free functions `http1_connect` and feature-gated `http2_connect` are also
available. `Connection`, `ResponseFuture`, `HttpVersion`, and server types
are reused rather than duplicating the protocol layer. `Error<E>` preserves the
custom connector's error and distinguishes transport, HTTP and URI failures.

#### Custom transports

`XdpHttpClient::with_transport(connector, HttpVersion)` and
`ConnectionPool::with_transport(connector, HttpVersion, PoolConfig)` accept the
`Transport` trait, or a closure `Fn(Uri, HttpVersion) -> Future<Result<Io, E>>`.
Connected I/O implements `futures_io::AsyncRead + AsyncWrite + Unpin + 'static`;
connectors, their futures/I/O and errors need not be `Send`.
`connect_uri(Uri)` returns a persistent HTTP connection over that transport.

HTTP validates absolute URIs and rejects user information. The connector receives
the original URI, including scheme/authority/path/query, and the explicitly
selected HTTP version. It owns address resolution, routing, proxy and TLS policy,
and must return I/O suitable for that protocol or an error. The HTTP client has
no TLS fields, provider-specific branches, or implicit TLS setup.

```rust
let transport = move |uri, version| async move {
    // Application dialing, then optional TLS and ALPN for `version`.
    connect_transport(uri, version).await
};
let client = xdp_net_http::XdpHttpClient::with_transport(
    transport, xdp_net_http::HttpVersion::Http1,
);
let response = client.request(request).await?;
```

On servers, `serve_incoming(incoming, service)` and
`axum::serve_incoming(incoming, router)` accept caller-supplied connection-result
streams, including TLS-wrapped I/O. The existing native-listener `serve` helpers
remain conveniences, not a requirement to use native or built-in TLS transports.

#### Connection pooling

`ConnectionPool` is a cloneable worker-local pooled client. Its `request` URI rules
match `XdpHttpClient`; it returns `Response<PooledBody>`, which preserves Hyper
frames, trailers, errors, and size hints and works with `BodyExt` consumers.
Cache keys include scheme and authority, not path/query. HTTP and HTTPS for the
same host/port cannot share a cached connection. Separate pools do not share
connections across connector policies; keep a pool's transport policy stable
while cached entries exist, or clear/create a pool before changing it.

`PoolConfig` follows Hyper-util's idle policy: `idle_timeout = Some(90s)` and
`max_idle_per_host = usize::MAX` by default. There is no additional global/live
connection cap or cross-origin LRU eviction. The native reactor's 128-socket cap
(including backlog and closing sockets) remains authoritative; exhaustion
returns the native error, without waiting or evicting other origins.
`max_idle_per_host = 0` disables caching and HTTP/2 sharing. `idle_timeout = None`
disables idle expiry; a zero timeout discards connections once idle.

HTTP/1 connections remain exclusive until the complete response body is consumed;
dropping an incomplete body retires that connection. HTTP/2 readiness is not
idleness: shared connections stay protected while requests/bodies are active.
Outgoing uploads remain active independently of received response bodies, so an
early completed response cannot cause an unfinished upload to expire.
Concurrent first HTTP/2 requests share a dial, and cancelling one stream leaves
other streams intact. Closed cached connections may be replaced before dispatch,
but failed dispatched requests are never retried.

Positive idle timeouts require a timer-enabled Tokio runtime, already provided
by XdpApp. Expired entries are removed on checkout and periodic collection.
Pool expiry never cancels active requests; native TCP timeouts remain independent
and can close sockets earlier than the pool timeout.

```rust
let pool = xdp_net_http::ConnectionPool::new(worker.reactor.clone());
let response = pool.request(request).await?;
let bytes = response.into_body().collect().await?.to_bytes();
pool.clear();
```

`with_config(reactor, ClientConfig, PoolConfig)` selects protocol/TCP and cache
settings. Clear affects all clones, without cancelling in-flight requests/bodies;
those requests cannot return to the cache. Drop all pool clones (or clear the
cache), consume/drop response bodies, then await native socket cleanup before
returning an XdpApp callback. Idle maintenance stops when the last pool clone drops.

#### OpenSSL TLS

TLS runs on the same worker-local runtime and native TCP socket. There are no
extra threads, reactors, detached handshake tasks, or default handshake timeouts.
Native TCP timeouts remain independent. Applications can wrap individual
`TlsConnector::connect`/`TlsAcceptor::accept` operations in their own timeout.

Supply application-configured `openssl::ssl::SslConnector` and `SslAcceptor`
contexts for trust roots, certificate chains, private keys, TLS versions, and
optional client-certificate policy. No keys/certificates are embedded by the
library. `TlsConnector::new(context, server_name)` binds a fixed verification
name/SNI; dialing still uses a literal IPv4 address, without DNS resolution.
The adapter enables peer and name verification even if the connector context
disabled peer verification. Application-supplied verification callbacks remain
the application's responsibility.

```rust
let connector = openssl::ssl::SslConnector::builder(openssl::ssl::SslMethod::tls())?;
let tls = xdp_net_http::tls::TlsConnector::new(connector.build(), "service.example")?;
let transport = xdp_net_http::tls::TlsTransport::new(
    worker.reactor.clone(), xdp_net::tcp::TcpOptions::default(), tls,
);
let client = xdp_net_http::XdpHttpClient::with_transport(
    transport, xdp_net_http::HttpVersion::Http1,
);
```

This explicitly supplied `TlsTransport` requires `https` URIs, defaulting to port
443; `TcpConnector` remains `http`-only. There is no downgrade fallback.
Applications can instead supply their own TLS connector. HTTP/1 offers `http/1.1` ALPN
(absent ALPN is allowed); HTTP/2 offers only `h2` and requires that negotiation.
TLS/OpenSSL errors retain their causes through the client's `Connect` error.

Pass `TlsTransport` to `ConnectionPool::with_transport` for a pool with that
HTTPS-only connector. Its private TLS policy is fixed and shared only with the
pool's clones. The existing request/upload/body ownership and clear/drop rules apply.

For a TLS server, set certificate/key and call `tls::configure_alpn(&mut builder)`
before building the acceptor. This selects supported HTTP protocols, preferring
HTTP/2 when enabled. Supply the resulting `tls::incoming` stream to the ordinary
HTTP/axum incoming API:

```rust
let incoming = xdp_net_http::tls::incoming(
    listener, acceptor, std::num::NonZeroUsize::new(16).unwrap(),
);
xdp_net_http::axum::serve_incoming(incoming, router)
.with_graceful_shutdown(http_shutdown)
.await?;
```

The nonzero limit bounds simultaneous peer handshakes, not live HTTP connections.
Failed handshakes are logged and isolated; native accept errors remain terminal.
A stalled peer occupies one slot until cancellation; other peers progress while
slots remain. No timeout means all slots can be occupied indefinitely, so
applications needing a deadline should use their own incoming/handshake policy.
HTTP graceful shutdown drops incoming and cancels pending handshakes before
draining accepted HTTP connections. Configure a tracing subscriber for failures.

`TlsStream` implements futures-I/O. OpenSSL's internal BIO flush is submission-only
because its flush callback does not mark WouldBlock as retryable; public TLS
flush still waits for native TCP acknowledgment. Close sends `close_notify` once,
then flushes ciphertext and closes TCP's write half, preserving reads until peer
TLS EOF. Dropping a stream alone does not promise `close_notify`. Bare transport
EOF is not automatically accepted as clean TLS EOF.

Native streams need no bridge or explicit compatibility wrapper. Serve inside
the worker's existing LocalSet:

```rust
xdp_net_http::axum::serve(listener, router)
    .http1_half_close(true)
    .with_graceful_shutdown(http_shutdown)
    .await?;
```

`serve(listener, service)` supports cloneable Tower services. `incoming(listener)`
adapts a native listener, while `serve_incoming` supports caller-supplied incoming
streams. Accept errors are terminal, without automatic native OOM retries.

`http1_half_close(true)` preserves responses after a client's write-half FIN.
`http-local` owns and joins connection tasks; accept errors and task panics are
terminal, while individual HTTP connection errors are logged and isolated.
There is no default HTTP drain timeout. For graceful XdpApp completion, use a
separate HTTP shutdown signal, await HTTP drain and native socket cleanup, then
return the worker callback. Requesting XdpApp shutdown instead cancels callbacks.
HTTP dependencies remain in `xdp-net-http`, not the core `xdp-net` dependency
graph. Clients and native servers remain worker-local, including when
`http-local` has been built with HTTP/2 by another dependency; the client's
`http2` feature must be enabled to select that protocol.

Runnable examples (build as the normal user; run the resulting executable with
privileges only on a dedicated test interface):

```bash
cargo build -p xdp-net-http --examples --features http2,axum,openssl --locked --jobs 1
sudo -A target/debug/examples/http_client server0 http://192.0.2.1:8001/
sudo -A target/debug/examples/http_client server0 http://192.0.2.1:8001/ --protocol http2
sudo -A target/debug/examples/http_client server0 http://192.0.2.1:8001/ --pool --requests 5
sudo -A target/debug/examples/axum_server server0 --port 8000
sudo -A target/debug/examples/http_client server0 https://192.0.2.1:8443/ --ca ca.pem --tls-server-name service.example --pool
sudo -A target/debug/examples/axum_server server0 --port 8443 --cert server-chain.pem --key server-key.pem
```

The [client](../crates/xdp-net-http/examples/http_client.rs) caps response collection
at 1 MiB. The [axum server](../crates/xdp-net-http/examples/axum_server.rs) caps request
bodies at 1 MiB; Ctrl+C signals HTTP drain rather than cancelling XdpApp.
Both wait for native socket cleanup before callback completion. HTTP/2 is
cleartext or optional OpenSSL TLS. Worker-local gRPC is provided separately below.

Writes preserve partial-I/O semantics. `flush()` waits for acknowledgment;
`close()` flushes then issues write-half FIN while retaining the readable
half. Cancelling accept/read/write does not consume additional data or
connections. Cancelling connect aborts its socket.

The 128-socket cap includes listener backlog, live streams, and closing
sockets. Exceeding it returns `OutOfMemory`. Buffers default to 4 KiB per
direction and can be configured from 1 byte to 1 MiB.

For graceful shutdown, drop listeners, close/drop streams, wait for
`socket_count()` to reach zero, and call `handle.shutdown()`. The reactor
returns the device for final checks. Failure/shutdown with live sockets wakes
pending operations with `BrokenPipe`; reactor cancellation cannot flush
outstanding packets.

Dropped streams retain the configured TCP timeout as their graceful-close
budget; disabling TCP timeouts still leaves a ten-second drop budget. FIN
retransmissions can back off within that budget. Expiry logs a diagnostic and
resets only the expired connection, without stopping unrelated traffic.
The socket and port stay owned until reset submission, which has a separate
two-second deadline. Failure to submit the reset still fails the reactor,
with queue, socket state/endpoints, and queued byte counts in the error.
Completed graceful-close paths also preserve the port reuse guard when TCP
times out and submits its reset within one egress poll, before cleanup runs.
TIME_WAIT entries are reclaimed early rather than implementing full 2-MSL
retention; this remains a prototype limitation.

### gRPC application APIs

The separate [`xdp-net-tonic`](../crates/xdp-net-tonic) crate reuses published
`http-local`'s local tonic adapters and `xdp-net-http`'s HTTP/2 transport boundary.
By default it does not enable tonic's native `transport` feature or choose a
TLS provider. The [standard tonic bridge](#standard-tonic-transport-bridge)
is optional and does not change the worker-local APIs below.

```toml
xdp-net-tonic = { path = "crates/xdp-net-tonic" }
tonic = { version = "0.14", default-features = false, features = ["codegen"] }
```

Generated clients use `Client::new(channel)`:

```rust
let channel = xdp_net_tonic::connect(
    &worker.reactor, "http://192.0.2.1:50051".parse()?,
).await?;
let mut client = MyServiceClient::new(channel);
let response = client.my_rpc(request).await?;
```

`connect(&reactor, Uri)` uses native TCP defaults and cleartext HTTP/2.
It requires an absolute `http` endpoint with a literal IPv4 host and nonzero
port; HTTP's default port is 80, not an implicit gRPC port 50051.
Native source-port/RSS allocation remains unchanged.
`connect_with_transport(connector, Uri)` accepts `Transport` or its closure
implementation, validates the endpoint before dialing, and always requests
`HttpVersion::Http2`. `ConnectError<E>` preserves endpoint, connector and
HTTP handshake errors. RPC failures remain ordinary `tonic::Status` values.
`Channel::new(connection, endpoint)` accepts an already-handshaken HTTP/2
connection without starting another driver.

The connector sees the full endpoint URI. The channel supplies its scheme and
authority to generated RPC method paths; endpoint path/query is not prepended
to those paths. Channels are worker-local and not `Clone`; returned streaming
responses can outlive the client. There is no implicit reconnect, retry,
load balancing, or pool.
Transport futures and I/O need not be `Send`, but tonic's generated service,
handler, message, request-stream and response-body bounds are unchanged.
Use the existing worker LocalSet, not `tokio::spawn`, for native clients.

For a server:

```rust
let routes = xdp_net_tonic::Routes::new(MyServiceServer::new(service));
xdp_net_tonic::serve(listener, routes)
    .with_graceful_shutdown(grpc_shutdown)
    .await?;
```

`serve_incoming(incoming, routes)` receives caller-supplied connection results
and futures-I/O, including TLS. Server protocol handling and tracked task
lifecycle are inherited from `http-local`, not `tonic::transport::Server`.
Native tonic endpoint/server transport settings, peer-address/TLS connection
extensions, and server deadline middleware are not automatically installed.
Applications may add appropriate service middleware and local future timeouts.
Setting `grpc-timeout` alone does not install tonic transport's server timeout layer.

For optional OpenSSL, enable `xdp-net-http`'s `openssl` feature in the application
and pass configured transport infrastructure explicitly:

```rust
let transport = xdp_net_http::tls::TlsTransport::new(
    worker.reactor.clone(), xdp_net::tcp::TcpOptions::default(), tls_connector,
);
let channel = xdp_net_tonic::connect_with_transport(
    transport, "https://192.0.2.1:50051".parse()?,
).await?;

let incoming = xdp_net_http::tls::incoming(
    listener, tls_acceptor, std::num::NonZeroUsize::new(16).unwrap(),
);
xdp_net_tonic::serve_incoming(incoming, routes)
    .with_graceful_shutdown(grpc_shutdown)
    .await?;
```

The connector owns certificate verification/SNI and requires `h2` ALPN.
The application configures server certificates and ALPN on its acceptor.
Other transport/TLS providers can implement the same boundary.

Finish/drop RPC futures and streams before waiting for native socket cleanup.
Use a separate gRPC graceful-shutdown signal and await the server before
returning an XdpApp callback; XdpApp shutdown instead cancels callbacks.
No default drain or TLS-handshake deadline is added. Individual HTTP errors
are logged/isolated; accept errors and task panics remain terminal.

Runnable examples, only on a dedicated test interface:

```sh
cargo build -p xdp-net-tonic --examples --locked --jobs 1
sudo -A target/debug/examples/grpc_server server0 --port 50051
sudo -A target/debug/examples/grpc_client server0 http://192.0.2.1:50051/
```

The [client](../crates/xdp-net-tonic/examples/grpc_client.rs) exercises unary and
bidirectional RPCs. The [server](../crates/xdp-net-tonic/examples/grpc_server.rs)
offers all four RPC shapes, caps messages/aggregate uploads at 1 MiB of payload,
and handles Ctrl+C through gRPC drain. Both await native socket cleanup.
Their [schema](../crates/xdp-net-tonic/examples/support/echo.proto) and generated
client/service code are example/test fixtures, not a public library protocol.
The checked-in code was generated with tonic-prost-build 0.14 using
`build_transport(false)` and `bytes(".")`; normal builds and CI need no `protoc`
or protobuf build script. Applications generate their own service schemas.

### Standard tonic transport bridge

See the [bridge guide and runnable examples](../crates/xdp-net-tonic/README.md#standard-tonic-transport)
for standard `Server::serve_with_incoming_shutdown` and
`Endpoint::connect_with_connector` on an external runtime. `bridge` uses
`BridgeIncoming`, `BridgeIo` and `BridgeConnector`; `bridge-tls` also
supplies `BridgeTransport` and implements `tonic_tls::Incoming`.
Endpoints require `http://IPv4:port` for cleartext or `https://IPv4:port`
for the TLS transport. Neither connector falls back to the kernel stack.

`BridgeIncoming` reports a failed connection handoff as `ConnectionAborted`
and continues. It logs a terminal listener failure, yields the error once,
then ends. Tonic may return success on end of stream, so distinguish an
unexpected stop from your own graceful shutdown signal. Keep XDP running
through the gRPC drain. The tonic adapter forwards writes eagerly: its
flush checks relay health, not TCP acknowledgment, so OpenSSL BIO flushes
do not block. Raw `BridgeTcpStream` flush semantics are unchanged.

## Development checks

```sh
cargo fmt --all -- --check
cargo test --workspace --locked --jobs 1
cargo clippy --workspace --all-targets --locked --jobs 1 -- -D warnings
```
