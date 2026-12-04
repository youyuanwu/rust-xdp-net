# rust-xdp-net

Linux AF_XDP packet I/O and thread-local async TCP using
[xsk-rs](https://github.com/DouglasGray/xsk-rs), libxdp, and smoltcp.
Tokio LocalSet and hyper HTTP/1.1 interoperability are verified.
Two-queue raw delivery and worker-local passive TCP are verified, including
shared-IP/port flow ownership and bounded ARP-reply sharing.
Axum, HTTP/2, and tonic follow only after per-queue
ownership, flow steering, and ARP/neighbor handling are verified.
See the [design](docs/Design.md) for the architecture and the dedicated
[multi-queue design](docs/MultiQueue.md) for the next milestone.
The [ARP design](docs/ARP.md) describes bounded reply sharing and neighbor-cache
ownership.

## Workspace

| Crate | Purpose |
| --- | --- |
| `xdp-net` | Owned packet pools, smoltcp device, reactor, futures-io async TCP |
| `xdp-net-test` | Test-support library plus raw, TCP, and HTTP/1.1 integration tests |
| `xtask` | Unprivileged archive building and supervised prebuilt nextest execution |

Integration tests run Rust code in-process with typed readiness/shutdown
channels and reports. Packet, synchronous TCP, and async TCP helpers are
modules in the `xdp-net-test` library under `src/`, not separate crates or CLI
binaries. Scenario steps and assertions live in modules under `tests/networking/` as
ordinary Rust tests, with shared scenario functions parameterized by backend
and explicit tests for synchronous and async TCP. There are no test-generation
macros or scenario dispatchers. A small `main.rs` includes the modules as one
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
  sudo -A apt-get install build-essential pkg-config clang libclang-dev libelf-dev zlib1g-dev
  ```

The crate builds vendored libxdp/libbpf; system libxdp is not required.

## Simple TCP example

[tcp_echo.rs](crates/xdp-net/examples/tcp_echo.rs) echoes one connection, then
shuts down cleanly. The reactor and echo future run together on one thread.

```sh
cargo build -p xdp-net --example tcp_echo --jobs 1
sudo -A target/debug/examples/tcp_echo server0
```

Use a **dedicated** interface in place of `server0`, never the host's uplink.
The example reads its MAC and uses `192.0.2.2/24` only in smoltcp; do not assign
that address to Linux. From a peer on the same link with `192.0.2.1/24`:

```sh
printf 'hello\n' | nc -N 192.0.2.2 8000
```

For veth, disable TX checksum, TSO, GSO, and GRO offloads on both test endpoints,
as the integration harness does. This example uses generic XDP and copy mode.

## Passive ARP queue observer

[arp_rx_queues.rs](crates/xdp-net/examples/arp_rx_queues.rs) observes the kernel's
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
See the [ARP design](docs/ARP.md#observing-queue-placement) for limitations.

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
[the integration profile](.config/nextest.toml), with no retries.
The `networking` target requires the explicit `integration` Cargo feature,
which archive creation enables. Ordinary `cargo test` runs only unprivileged
tests; the privileged cases have no `#[ignore]` markers.

Filter and list cases using nextest filtersets:

```sh
target/debug/xtask run --list
target/debug/xtask run 'test(raw::)'
target/debug/xtask run 'test(multi_queue::)'
target/debug/xtask run 'test(sync_tcp::)'
target/debug/xtask run 'test(async_tcp::)'
target/debug/xtask run 'test(cancelled) or test(reset)'
```

Listing does not require sudo. A run matching no tests fails rather than
reporting success.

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

All 43 cases are defined in
[the Rust integration target](crates/xdp-net-test/tests/networking/main.rs).
Per-case [RAII helpers](crates/xdp-net-test/src/lib.rs) create fresh
namespaces and a veth pair. Raw cases use one namespace; TCP cases use an
independent Linux kernel peer:

```text
Linux TCP/IP, 192.0.2.1/24 <-- veth --> XdpDevice + smoltcp, 192.0.2.2/24
```

The server IP is never assigned to the kernel. Server code runs on a dedicated
Rust thread inside its namespace, not as an external diagnostic process.
The test thread enters the client namespace and restores its original
namespace on cleanup.

### Raw packets: 2 cases

- A complete 60-byte Ethernet frame and TX completion.
- Bidirectional pressure and 10,000 frames per direction: 2,500 each of 60,
  128, 512, and 1514 bytes. Verify all bytes, per-run identifiers, sequences,
  duplicates, and final ownership accounting.
- Exhaust 32-frame RX/TX pools with 16-entry rings, pause receiver
  consumption, then recover without premature reuse or kernel drops.

The loss-free duplex phase uses an eight-frame outstanding window; pressure
tests do not send beyond RX capacity. These are not arbitrary-overload
loss-free guarantees.

### Multi-queue raw packets and workers: 7 cases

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

The original two cases poll both sockets on one thread. Five additional cases
construct and drive each socket/UMEM on its own worker, verify 10,000 exact
frames per worker, and exercise acknowledged pause/resume with queued RX:
one worker completes 10,000 transfers while the paused worker consumes none,
then the paused queue recovers. Reports include thread identity, polling rounds,
packet counters, and frame ownership.

Startup failure after binding either queue, unexpected worker failure, and
panic cleanup must join all started workers and leave no XDP attachment.
Control/join deadlines are bounded; a stuck thread aborts the test process for
supervisor cleanup rather than detaching a live namespace owner. Kernel XSK
pool release is deferred, so immediate same-interface rebind is not guaranteed.

These raw cases remain separate from the TCP cases below. Physical-NIC RSS
and performance scaling remain unverified.

### Multi-queue passive TCP: 6 cases

- Two owning threads create separate smoltcp interfaces, reactors, and listeners
  for the same `192.0.2.2:8000`, with thread-local streams and no shared stack lock.
- Eight concurrent Linux connections, four per queue, each echo exactly 1 MiB
  through 4 KiB socket buffers. Stable source-tuple steering and per-worker
  tuple/byte reports prove ownership; capture checks Ethernet and checksums.
- ARP replies deliberately enter queue zero while worker one needs resolution.
  Queue zero distributes replies through preallocated lock-free SPSC rings
  into each other stack's normal receive path.
- The queue-zero ARP ingress contract is explicit: a real ARP request steered
  to queue one fails the group with the cause preserved through cleanup.
- Pausing one TCP worker leaves the other worker's established transfer and timer
  progressing; resuming recovers the queued payload and orderly EOF.
- Startup rollback, worker failure, and panic cleanup preserve failures and leave
  no attachment. Shutdown waits for both reactors to drain before releasing
  their ARP endpoints.

Unprivileged tests cover queue-zero membership, ordered multi-consumer delivery,
ARP saturation/disconnection, unexpected-queue ARP, and normal-stack
validation, learning, expiry, and re-learning using controlled time. Each
nonzero worker's inbox holds 16 fixed 42-byte replies; a reactor round handles
at most eight copied replies. Queue zero has no copy inbox. The ARP transport's
lock-free guarantee excludes test lifecycle/control channels and executor/kernel
operations. Capture uses a read-back-verified, bounded 32 MiB receive buffer
and drains queued packets before checking for capture loss.

The worker coordinator is test support, not a production service API.
Multi-queue active opens are not implemented: ARP-sharing reactors explicitly
reject `connect` until port ownership and reverse steering are supported.
End-to-end neighbor-expiry/control-saturation gates and physical RSS remain.

### Synchronous TCP: 10 cases

- Dynamic ARP resolution and exact ICMP echo.
- Short/near-MTU payloads and an exact 1 MiB echo through 4 KiB socket buffers.
- 100 sequential connections and eight concurrent Linux clients.
- Paused-reader flow control with an observed zero TCP window and recovery.
- Graceful EOF, reset, and reconnect.
- Actual 40 ms client-egress delay, verified with qdisc counters and timing.
- Dropped client ACKs with nonzero qdisc drops and captured smoltcp
  retransmission, followed by exact-once delivery.
- Active TCP open to a Linux echo server with another exact 1 MiB transfer.
- A two-second smoltcp connection timeout with TCP replies blocked and ARP
  still enabled.

### Async TCP: 15 cases

Run the same ten scenarios through futures-io TCP sockets on Tokio LocalSet,
plus:

- Partial writes and a 1 MiB response sent only after the Linux peer observes
  write-half EOF.
- Cancellation and reclamation of 32 pending connects under a TCP blackhole.
- A cancelled pending read followed by a successful exact read.
- Reactor shutdown waking a pending accept.
- TCP progress during unrelated ingress, with a Tokio heartbeat that must
  progress without any observed scheduling gap reaching 500 ms.

### HTTP/1.1: 2 cases

A hyper server runs on the same LocalSet as the reactor. The independent
Linux client uses standard-library TCP sockets and checks HTTP framing,
status, and exact response bodies:

- Multiple requests on one keep-alive connection, including an empty body
  and a 1 MiB request/response through 4 KiB TCP buffers.
- A paused client reader with captured zero-window flow control, then exact
  recovery. The final request half-closes the client's write side before
  reading the response and verifies the server's closing EOF.
- Eight concurrent clients, each receiving its exact 64 KiB response.

These cases retain the async heartbeat, zero remaining sockets, and final
frame-ownership checks. They do not establish HTTP/2, axum, or tonic support.

The [Rust capture helper](crates/xdp-net-test/src/capture.rs) checks
Ethernet size limits and IPv4/TCP checksums, and supplies ARP, flow-control,
and retransmission evidence. Capture errors or dropped capture packets fail
the case. Offloads are disabled and read back only on test-owned veths.
Impairment is applied on Linux-client egress because AF_XDP copy-mode TX
bypasses the normal server egress qdisc.

Each successful case verifies TX completion accounting and final RX/TX
ownership; async runs additionally require zero remaining sockets. Typed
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

`runtime::Reactor` owns the device/interface and drives completions, refills,
bounded ingress, egress, and timers with cooperative yields. The core library
has no Tokio dependency. It currently polls continuously even while idle.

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

For hyper HTTP/1.1, wrap the adapted stream in `hyper_util::rt::TokioIo`:

```rust
use tokio_util::compat::FuturesAsyncReadCompatExt;

let io = hyper_util::rt::TokioIo::new(stream.compat());
```

Pass it to `hyper::server::conn::http1::Builder::serve_connection`. Drive the
connection with `spawn_local` while the reactor runs on the same LocalSet;
HTTP/1.1 does not require a separate hyper executor adapter. If clients
may send FIN before reading their response, enable the builder's
`half_close(true)`. Hyper dependencies belong to the application, not
`xdp-net`, as does `tokio-util`. Axum, HTTP/2, and tonic integrations remain
future work.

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

The two-second orphan-close/reset deadline fails the reactor explicitly on
expiry. TIME_WAIT entries are reclaimed early rather than implementing full
2-MSL retention. These are prototype limitations.

## Development checks

```sh
cargo fmt --all -- --check
cargo test --workspace --locked --jobs 1
cargo clippy --workspace --all-targets --locked --jobs 1 -- -D warnings
```
