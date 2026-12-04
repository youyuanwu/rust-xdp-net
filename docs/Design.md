# Design: AF_XDP-backed async networking

Status: owned packet queues, sustained raw-I/O verification, synchronous
smoltcp TCP/IP, a cooperative reactor with thread-local futures-io TCP, and
hyper HTTP/1.1 interoperability through tokio-util compatibility are implemented.
Axum, HTTP/2, and tonic integration below remains proposed.

## Objective

Build an AF_XDP-backed Rust networking library with capabilities similar to
[rust-dpdk-net](https://github.com/youyuanwu/rust-dpdk-net):

- A userspace TCP/IP stack using smoltcp.
- Async TCP listeners and streams.
- Integration with Tokio, hyper, axum, and tonic.
- Eventually, UDP and multi-queue scaling.

Replace the DPDK packet-I/O backend, not the TCP/IP stack. Functional parity and
performance parity are separate goals. AF_XDP still involves kernel execution;
copy mode also copies packet data between kernel buffers and UMEM. Neither
native XDP nor AF_XDP zero-copy implies application-level zero-copy.

Both synchronous and async userspace TCP now communicate with an ordinary
Linux peer over isolated veths. Hyper HTTP/1.1 now works on Tokio LocalSet;
the next framework milestone is axum routing,
keeping the kernel-peer tests as interoperability gates.

## Current evidence

The [packet-I/O library](../crates/xdp-net/src/lib.rs),
[packet test helpers](../crates/xdp-net-test/src/packets.rs), and
[Rust integration cases](../crates/xdp-net-test/tests/networking/raw.rs) already demonstrate:

- AF_XDP socket creation through xsk-rs/libxdp.
- Generic/SKB XDP redirection and explicitly selected AF_XDP copy mode.
- Transmission and exact reception of a 60-byte Ethernet frame.
- Reclamation of its TX buffer through the completion queue.
- Exact verification of 10,000 frames per direction, with 2,500 each of 60,
  128, 512, and 1514 bytes, using per-run identifiers and sequence tracking.
- TX pool exhaustion and ring backpressure with 32-frame pools and 16-entry
  rings, paused RX consumption, and subsequent bidirectional recovery.
- Final ownership conservation, complete TX reclamation, and no observed
  kernel drops or invalid descriptors in these loss-free tests.
- A five-second failure when the receiver is on a disconnected veth pair.
- Namespace cleanup without changing the host's active interfaces or routes.

The library keeps raw descriptors private, queues TX in bounded storage, and
returns received packets through borrowed tokens that recycle on drop.
Focused unit tests cover ownership violations, invalid descriptors, and RX
lease recovery during unwinding.

The [smoltcp device adapter](../crates/xdp-net/src/device.rs),
[synchronous TCP helpers](../crates/xdp-net-test/src/sync_tcp.rs), and
[kernel-peer Rust cases](../crates/xdp-net-test/tests/networking/sync_tcp.rs) additionally demonstrate:

- Paired RX/TX token reservation without consuming RX under TX backpressure,
  with unused TX reservations returned on drop or unwinding.
- Dynamic ARP, ICMP echo, Ethernet size limits, and software IPv4/TCP checksums
  checked by an independent capture.
- 100 sequential TCP connections, eight concurrent clients, and an exact
  1 MiB transfer with 4 KiB socket buffers.
- A paused reader with observed zero-window flow control and recovery, orderly
  EOF, reset, and reconnect.
- Observable client-egress delay and dropped ACKs, with qdisc counters and
  captured userspace payload retransmission proving actual impairment/recovery.
- Active TCP open to a Linux server with another exact 1 MiB transfer.
- A two-second smoltcp connection timeout with TCP replies blocked and ARP
  enabled, proving timer progress without TCP ingress.
- Final TX reclamation and RX ownership conservation.

The TCP harness verifies namespace-scoped offload changes before testing,
fails if capture evidence is incomplete, and keeps the server IP out of the
kernel configuration.

The [reactor](../crates/xdp-net/src/runtime.rs),
[async TCP API](../crates/xdp-net/src/tcp.rs), and
[Tokio LocalSet helpers](../crates/xdp-net-test/src/async_tcp.rs) now pass all
the kernel-peer scenarios through futures-io traits. The
[async Rust cases](../crates/xdp-net-test/tests/networking/async_tcp.rs) additionally verify:

- Partial writes, pending read/write/flush wakeups, EOF versus reset, and
  receiving a full response after local write-half close.
- A cancelled pending accept, cancellation of reads without losing bytes,
  and 32 cancelled connects with no socket accumulation.
- Reactor shutdown waking a pending accept and failure wakeups in unit tests.
- Cooperative scheduling under unrelated ingress, with a Tokio heartbeat
  that progresses and never observes a gap of 500 ms or more.
- Final socket reclamation, complete TX reclamation, and RX ownership
  conservation.

Applications use `tokio-util`'s `compat` feature to adapt futures-io streams
to Tokio read/write traits, preserving partial I/O, acknowledgment flushes,
and write-half shutdown. The production library has no Tokio dependency or
custom Tokio I/O implementation. The
[HTTP helpers](../crates/xdp-net-test/src/http.rs) verify hyper HTTP/1.1 over
`hyper_util::rt::TokioIo::new(stream.compat())`, with the reactor and
connection tasks on one LocalSet:

- Multiple requests on one persistent connection, including empty and exact
  1 MiB request/response bodies with 4 KiB TCP buffers.
- A paused Linux reader with captured zero-window flow control and recovery.
- A client write-half FIN before reading the final response, followed by
  server EOF and complete socket/frame reclamation.
- Eight concurrent Linux clients with exact 64 KiB responses.

The client uses ordinary Linux TCP sockets and validates HTTP status, framing,
and response bytes independently of hyper. The existing timer-fairness and
ownership gates also cover these HTTP scenarios. HTTP/1.1 uses `spawn_local`
and needs no separate hyper executor implementation.

These are functional tests, not evidence of native-driver operation,
zero-copy, low idle CPU consumption, HTTP/2/framework compatibility, or
performance parity.

All integration cases are ordinary Rust `#[test]` functions in a target gated
by the explicit `integration` Cargo feature, not ignored tests. Default
`cargo test` runs only unprivileged cases. The
[archive runner](../xtask/src/main.rs) enables the feature and builds a
stable `target/network-tests.tar.zst` through nextest as the normal user.
It then elevates only a supervisor and nextest archive execution, never
Cargo or a new build. Repeated archive runs reuse the same compiled tests.
The [integration profile](../.config/nextest.toml) runs tests serially with
explicit slow-test termination.

The runner checks only effective UID: execution runs directly when already
root, otherwise it uses `sudo -A`. Archive building remains unprivileged.
There is no requirement-group registry, discovery parsing, or global
capability preflight. Each selected case performs its actual setup and fails
with normal diagnostics if tools, privileges, or kernel support are missing.
Unsupported environments are not reported as passing tests.

Per-test [RAII helpers](../crates/xdp-net-test/src/lib.rs) own
namespaces, capture, impairment, and server threads. Test-local raw,
synchronous TCP, and async TCP modules call `xdp-net` directly inside their
namespaces, using typed control
channels and reports rather than parsing subprocess stdout. The independent
peer uses ordinary Rust standard-library TCP sockets backed by Linux.
Namespace guards restore the current test thread's original namespace.
Nextest filtersets select cases independently; the supervisor also removes
only its invocation-owned namespace names after process termination, when
Rust destructors cannot run. Unexpected leaks fail otherwise successful runs.
There are no Python tests or Python runtime dependencies.

Machine inspection on 2026-12-03 found Linux `7.0.0-1019-azure` with BPF and
AF_XDP enabled. Both `eth0` (`hv_netvsc`) and `ens1` (`mana`) advertise native
XDP and redirection, but neither advertises AF_XDP zero-copy. Socket creation
was tested with elevated privileges; native attachment and packet transfer on
these interfaces were not tested.

## Architecture

```text
Applications: hyper / axum / tonic
                  |
Async TcpListener / TcpStream and framework adapters
                  |
Single-queue reactor: sockets, timers, bounded packet processing
                  |
smoltcp Interface + SocketSet
                  |
XdpDevice: smoltcp::phy::Device
                  |
Owned frame pools + RX/TX/fill/completion queues
                  |
xsk-rs -> libxdp-sys -> libxdp/libbpf -> Linux AF_XDP
```

### Dependency and crate boundaries

- Keep three workspace crates: `xdp-net` for the production library,
  `xdp-net-test` for reusable test infrastructure under `src/` and scenario
  steps/assertions in integration modules under `tests/networking/`, and `xtask` for nextest
  archive building and supervision. Explicit synchronous and async TCP tests
  call shared scenario functions parameterized by backend; there are no
  test-generation macros or scenario dispatchers. A small `main.rs` includes
  raw, harness, HTTP, synchronous TCP, async TCP, and shared TCP-scenario modules
  in one feature-gated `networking` test target.
  Test helpers have no standalone CLI wrappers or stdin/stdout control path.
- Keep reusable packet I/O in `xdp-net` and add the smoltcp adapter there.
- Use xsk-rs rather than adding a new bindgen/sys crate. It already provides
  resource lifetimes, memory mapping, configuration, queue operations, and
  frame access.
- Use smoltcp with Ethernet, IPv4, TCP, async wakers, and automatic ICMP echo
  replies for interoperability testing.
  Add other protocols when their tests require them.
- Add framework adapters only after async TCP works. Split them into a utility
  crate if their dependencies justify it; do not scaffold the entire DPDK
  workspace in advance.

The reference project's
[device adapter](https://github.com/youyuanwu/rust-dpdk-net/blob/main/dpdk-net/src/device/dpdk_device.rs),
[reactor](https://github.com/youyuanwu/rust-dpdk-net/blob/main/dpdk-net/src/runtime/reactor.rs),
and [TCP sockets](https://github.com/youyuanwu/rust-dpdk-net/blob/main/dpdk-net/src/socket/tcp.rs)
provide useful patterns. Its reactor is partly generic, but constructors,
handles, and socket types still reference `DpdkDevice`. They are not a
drop-in backend-neutral dependency. Adapt the concepts without bringing DPDK
into this project's dependency graph.

### Initial scope

Use one queue and one owning worker thread. Initially use generic XDP, copy
mode, a standard 1500-byte IP MTU, software checksums, and bounded buffers.
Do not initially implement shared UMEM between sockets, jumbo frames,
multi-buffer packets, RSS, CPU affinity, hardware offloads, or an OS-thread
bridge.

## Packet ownership and backpressure

xsk-rs is not a complete ownership-safe packet API. Its descriptors are
copyable, and queue operations and UMEM access expose unsafe contracts.
The library must confine these operations behind an owned-frame interface.
Do not expose freely copyable raw descriptors in the public socket API.

### Pools and state transitions

Initially give each queue its own UMEM, partitioned into disjoint RX and TX
frame pools. Never submit the same address to both pools.

```text
RX: free -> fill submitted -> RX consumed -> application token -> recycle
                ^                                               |
                +-----------------------------------------------+

TX: free -> reserved token -> pending TX -> submitted -> completion -> free
```

An unused RX token still returns its frame for recycling. An unused TX token
returns its reserved frame and pending-queue capacity without transmitting.
Only a completion returns a submitted TX frame to the free pool.

Required invariants:

1. A frame belongs to exactly one UMEM and one ownership state.
2. No userspace access occurs while a submitted frame is kernel-owned.
3. RX frames are read only after consuming an RX descriptor.
4. TX frames are not reused until their completion is consumed.
5. Payload references cannot outlive their frame token.
6. Every buffer and pending queue has a configured, finite capacity.

In debug tests, account for every frame:

```text
RX capacity = free + submitted-to-kernel + application-owned + awaiting-refill
TX capacity = free + reserved + pending-submission + in-flight
```

These are application ownership categories: an RX frame remains counted as
submitted until the application consumes its RX descriptor, and a TX frame
remains in flight until the application consumes its completion.

### smoltcp tokens

Implement `smoltcp::phy::Device`, `RxToken`, and `TxToken`.

- `receive()` returns an RX token and a TX token suitable for a response.
  Reserve the required TX resources before removing a received frame from
  the application's pending RX batch.
- `transmit()` returns `None` when a frame or bounded pending-TX slot is
  unavailable. It must not promise a token and later discard the packet.
- `TxToken::consume()` gives smoltcp the reserved writable buffer and commits
  the result to the bounded pending queue.
- RX token consumption borrows the received bytes and then recycles the frame.
  Split RX and TX state so the paired tokens can coexist without overlapping
  mutable access.

The worker retries pending TX when the ring is full and drains completion and
refill work even when no new application traffic arrives. Submission and
wakeup errors must preserve accurate ownership: a wakeup failure after
submission must not make an in-flight frame appear free or cause duplicate
submission.

Report Ethernet MTU according to the smoltcp `DeviceCapabilities` contract,
including link-layer overhead where required by that API. Validate the
configured MTU against usable UMEM frame space. A 1500-byte IP packet produces
a 1514-byte Ethernet frame without VLAN tags or FCS.

Do not advertise checksum offloads initially. Reject unsupported configuration
explicitly and validate descriptor bounds and unsupported multi-buffer flags
before constructing packet slices.

### Shutdown

Stop accepting new work, close sockets, and allow bounded time for pending
transmission and completions. On timeout, report outstanding work and close
the AF_XDP resources before releasing their UMEM. Preserve xsk-rs's resource
lifetimes; do not manually unmap memory still referenced by live sockets.

## Reactor and async sockets

The initial implementation uses a cooperative single-threaded polling worker,
following the reference project's model:

1. Drain completions and replenish the fill ring.
2. Flush pending TX.
3. Process a bounded ingress batch.
4. Drive smoltcp egress and timers.
5. Flush newly generated TX.
6. Yield to other application tasks.

Advance timers and egress even when ingress is empty. Limit ingress work so a
packet flood cannot indefinitely delay ACKs, retransmissions, shutdown, or
application tasks.

The synchronous TCP helper sleeps between polls; that behavior is not used
on the Tokio executor thread. The reactor initially accepts the CPU cost of
cooperative continuous polling. A later idle-wait implementation may use AF_XDP
readiness, but must also wake for application-originated TX, shutdown,
completions, and the next smoltcp timer deadline. RX readiness alone is not
sufficient.

Async sockets use smoltcp's send/receive wakers and expose
`futures_io::AsyncRead`/`AsyncWrite`. `flush()` waits for acknowledgment and
`close()` flushes before issuing write-half FIN, retaining the readable half.
Cancelled accept/read/write operations do not transfer additional data or
connections. Cancelled connects become aborted, reactor-owned closing sockets.
Applications adapt these streams with `tokio_util::compat::FuturesAsyncReadCompatExt`;
the wrapper's `poll_shutdown` delegates to the same write-half-close operation.
Hyper HTTP/1.1 wraps `stream.compat()` in `TokioIo` on a LocalSet.
Other framework integrations remain future work.

The reactor caps the socket set at 128 entries, including listener backlog,
active streams, and closing sockets. An accept reserves its replacement
before transferring a connection; exhaustion returns an explicit
`OutOfMemory` error without consuming it. TCP buffers default to 4 KiB per
direction and are individually capped at 1 MiB.

Dropped streams enter bounded graceful close, while cancelled connects and
dropped listeners abort. Closed sockets with a pending RST are retained until
smoltcp submits the reset. A two-second close/reset deadline fails the reactor
explicitly rather than silently losing ownership. TIME_WAIT sockets are
reaped early, so full 2-MSL retention and refined per-connection close-timeout
policy remain production-readiness work.

The application normally drops listeners, closes/drops streams, and waits for
zero sockets before requesting shutdown. Shutdown with live sockets or a
reactor failure aborts them and wakes pending I/O with `BrokenPipe`.
`Reactor::run()` returns its device after bounded TX draining. Cancelling the
reactor future also wakes sockets, but cannot flush packets.

Initially the reactor and its sockets are thread-local. Document that they
cannot be passed to `tokio::spawn` when they are not `Send`; use a local
executor/`LocalSet` and test framework-specific executor integration.
Implementing I/O traits alone does not establish axum or tonic compatibility.

## Verification milestones

Each milestone has an executable acceptance test. Do not equate feature
discovery or socket creation with successful packet transfer.

### 1. Sustained raw packet I/O

Extend the isolated harness before adding TCP:

- Exchange at least 10,000 sequence-tagged frames in each direction using a
  frame pool much smaller than the packet count.
- Cover 60-, 128-, 512-, and 1514-byte Ethernet frames.
- In the loss-free test, pace sends according to available buffers and verify
  every expected sequence and payload, with no duplicates.
- Use small rings, bidirectional bursts, and temporary receiver stalls to
  exercise completion draining, fill replenishment, and backpressure.
- Resume successfully after pressure and verify final frame accounting.

Intentional overload can drop packets; that is a separate test. Require
bounded queues, reported loss, recovery, and preserved ownership rather than
claiming AF_XDP guarantees loss-free delivery under arbitrary load.

### 2. smoltcp Ethernet/IP interoperability

Create two isolated namespaces with one end of a veth pair in each:

```text
Client namespace                    Server namespace
Linux TCP/IP                        XdpDevice + smoltcp
192.0.2.1/24 ---- veth pair ----     192.0.2.2/24 (userspace only)
```

Assign the server IP only to smoltcp, not to the server's kernel interface.
Attach XDP only on the server side so the client remains an independent
kernel-stack peer.

Before IP/TCP tests, use namespace-scoped `ethtool` commands to disable TX
checksum and segmentation offloads on the Linux peer and disable
GSO/GRO coalescing on the test-owned veth endpoints where applicable. Read back
the effective feature flags and fail setup with an actionable diagnostic if
the required settings cannot be established. Do not change physical-interface
offloads.

Linux-generated veth traffic can otherwise expose partial checksums or
oversized GSO packets to generic XDP. AF_XDP packet bytes do not carry the skb
checksum/offload contract into smoltcp, so such traffic can produce misleading
checksum or MTU failures. Keep smoltcp's software checksum validation enabled;
do not bypass it to make the test pass.

Acceptance:

- Resolve ARP dynamically; do not prepopulate neighbor entries.
- Verify an IP-level exchange, such as an ICMP echo when that feature is
  enabled.
- Verify reply checksums and MTU boundaries against the kernel peer.
- Assert that received frames fit the configured single-frame Ethernet limit
  (1514 bytes for the initial untagged, 1500-byte IP MTU).
- Record RX, TX, completion, and drop counters to diagnose failures.

### 3. Synchronous TCP echo

Before async wrappers, drive smoltcp directly from the packet loop.

Acceptance:

- A normal Linux TCP client connects to the userspace listener and receives
  the exact bytes it sent.
- Transfer at least 1 MiB with socket buffers smaller than the transfer, using
  both short and near-MTU segments.
- Verify 100 sequential connections and at least eight concurrent clients.
- Pause a reader to exercise TCP flow control and bounded buffering.
- Apply controlled delay/loss on the Linux client's egress, inside its test
  namespace, and verify eventual exact delivery within a test deadline.
- Record impairment configuration and qdisc counter deltas proving that test
  traffic traversed the impaired path and that the loss case injected nonzero
  drops. For delay tests, verify the added delay is observable.
- Require packet-capture or protocol-counter evidence of actual TCP
  retransmission and recovery, including a case exercising smoltcp's own
  retransmission timer, for example by temporarily dropping client ACKs.
  Successful delivery without observed impairment/recovery is not a pass.
- Verify orderly close, reset, and connection timeout.
- Verify active open against a Linux TCP server as well as passive accept.

Tests must handle partial reads and writes; one `recv` call is not a message
boundary. Successful data exchange must depend on the AF_XDP/smoltcp server,
not an accidentally configured kernel listener.

AF_XDP copy-mode TX uses a direct transmit path that bypasses the normal
egress qdisc. Do not assume a server-side netem qdisc impairs AF_XDP-generated
traffic. The Linux client's normal socket egress traverses its qdisc, making
it the initial impairment point for client data and ACKs. Any later topology
for independently impairing server-to-client packets must likewise prove
that traffic actually crosses its impairment point.

### 4. Async TCP and scheduling

Run the same interoperability tests through the public async API.

Additionally verify that blocked operations wake, unrelated tasks and timers
make progress during sustained ingress, retransmission timers run without
ingress, cancellation releases resources, and repeated connection churn does
not accumulate sockets or frames.

### 5. Framework integration

Add gates in increasing dependency order:

1. Completed: hyper HTTP/1.1 request/response on Tokio LocalSet.
2. axum routing and concurrent requests.
3. HTTP/2 persistent and multiplexed requests.
4. tonic unary and streaming gRPC.

Check exact bodies, large bodies, backpressure, cancellation, and graceful
shutdown. Add client adapters, TLS, UDP, QUIC, and HTTP/3 as separate follow-up
features, not prerequisites for the initial TCP milestone.

### 6. Native NIC operation

Use a dedicated interface or an explicitly approved test environment with an
independent peer. Do not attach the default redirect-all program to the
machine's management interface.

- Force driver/native XDP and AF_XDP copy mode, failing rather than silently
  falling back to generic mode.
- Verify ARP, TCP interoperability, and repeated attachment/cleanup.
- For coexistence on an active interface, first implement selective XDP
  redirection for the userspace address and its required ARP traffic, with
  unrelated traffic taking `XDP_PASS`.
- Verify ordinary host networking remains functional.
- Treat zero-copy as a separate capability test; it is not advertised by this
  machine's current interfaces.

Custom XDP program loading and XSK map management become necessary for
selective dispatch. Decide on Aya versus libbpf/libxdp integration when that
requirement is implemented, rather than adding a second loader now.

### 7. Scaling and performance

Only after single-queue correctness, add queue-per-worker scaling, RSS
validation, and ARP/neighbor handling across queues. Verify that each flow
reaches the worker owning its TCP state and that all workers can resolve
neighbors; do not assume broadcast ARP reaches every queue.

Benchmark generic/copy, native/copy, and zero-copy only where supported.
Report throughput, p50/p99 latency, CPU usage including idle usage, memory,
and packet drops. Compare with ordinary Tokio networking using matched
payloads, concurrency, CPU budgets, MTU, and topology. Do not infer
DPDK-equivalent performance from functional parity.

## Test and deployment safety

- Build as the normal user with limited Cargo concurrency; elevate only
  commands that need network/BPF privileges using `sudo -A`.
- Create uniquely named, project-owned namespaces and all test links inside
  those namespaces. Never repurpose unrelated interfaces or clusters.
- Use finite protocol and process deadlines; fail nonzero with actionable
  diagnostics.
- Clean up on success, failure, and ordinary interruption. Document recovery
  for uncatchable termination.
- Keep generic/copy veth tests as the portable Linux baseline. Gate native
  NIC and zero-copy tests separately with explicit capability requirements.
- Do not mount bpffs, change host-wide sysctls/offloads, or modify routes
  merely to make the baseline test pass.
- Confine offload changes and impairment qdiscs to test-owned veth interfaces
  in the isolated namespaces; remove them with namespace cleanup.

## Immediate implementation sequence

1. Completed: sustained bidirectional tests and owned frame-pool handling in
   `xdp-net`.
2. Completed: a single-queue smoltcp `XdpDevice` in `xdp-net`.
3. Completed: ARP and synchronous TCP interoperability against the
   namespace-isolated Linux peer, including flow control and measured impairment.
4. Completed: the cooperative reactor and async socket layer, verified on Tokio
   LocalSet with the existing interoperability and packet ownership gates.
5. Completed: tokio-util compatibility and hyper HTTP/1.1 on LocalSet,
   including keep-alive, large bodies, backpressure, half-close, and concurrency.
6. Next: axum routing, followed by HTTP/2 and tonic integrations with explicit
   local-executor compatibility checks.

This sequence validates the AF_XDP-specific risks first and preserves the
raw-packet regression tests while building toward application-level support.
