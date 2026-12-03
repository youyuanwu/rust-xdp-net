# Design: AF_XDP-backed async networking

Status: owned packet queues, sustained raw-I/O verification, and synchronous
smoltcp TCP/IP interoperability are implemented. The async/runtime/framework
layers below remain proposed.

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

The userspace TCP echo milestone now communicates with an ordinary Linux TCP
peer over isolated veths. The next milestone is the reactor and async socket
API, keeping the kernel-peer tests as interoperability gates.

## Current evidence

The [packet-I/O library](../crates/xdp-net/src/lib.rs),
[smoke-test crate](../crates/xdp-smoke/src/main.rs), and
[raw unittest cases](../tests/integration/test_xdp.py) already demonstrate:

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
[TCP diagnostic](../crates/tcp-smoke/src/main.rs), and
[kernel-peer unittest cases](../tests/integration/test_tcp.py) additionally demonstrate:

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
kernel configuration. These tests do not establish native-driver operation,
zero-copy, async semantics, or performance parity.

The [launchers](../scripts/test_tcp.py) build Rust without root and then
elevate built-in unittest using the same Python interpreter. Per-test
[resource contexts](../tests/integration/resources.py) own fresh namespaces, known child
processes, capture lifetime, and cleanup, restoring the runner's original
network namespace after each TCP case. Echo-server contexts request graceful
shutdown over stdin and still verify final ownership; they do not depend on
a fixed suite-wide connection count. Cases support independent selection and
payload-size subtests without external Python dependencies or parallel execution.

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

- Keep `xdp-smoke` as a small diagnostic and integration test.
- Keep reusable packet I/O in `xdp-net` and add the smoltcp adapter there.
- Use xsk-rs rather than adding a new bindgen/sys crate. It already provides
  resource lifetimes, memory mapping, configuration, queue operations, and
  frame access.
- Use smoltcp with Ethernet, IPv4, TCP, and automatic ICMP echo replies for
  interoperability testing. Enable async support with the future socket API.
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

Start with a cooperative single-threaded polling worker, following the
reference project's model:

1. Drain completions and replenish the fill ring.
2. Flush pending TX.
3. Process a bounded ingress batch.
4. Drive smoltcp egress and timers.
5. Flush newly generated TX.
6. Yield to other application tasks.

Advance timers and egress even when ingress is empty. Limit ingress work so a
packet flood cannot indefinitely delay ACKs, retransmissions, shutdown, or
application tasks.

The existing smoke test uses blocking polling; do not copy that behavior onto
a Tokio executor thread. Initially accept the CPU cost of cooperative
continuous polling. A later idle-wait implementation may use AF_XDP
readiness, but must also wake for application-originated TX, shutdown,
completions, and the next smoltcp timer deadline. RX readiness alone is not
sufficient.

Async sockets should use smoltcp's send/receive wakers and expose
`futures_io::AsyncRead`/`AsyncWrite`, with explicit compatibility adapters for
Tokio consumers. Verify accept, active connect, partial I/O, backpressure, EOF,
reset, half-close, and cancellation behavior.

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

1. hyper HTTP/1.1 request/response.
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
4. Next: add the reactor and async socket layer, retaining the existing
   interoperability and packet ownership gates.

This sequence validates the AF_XDP-specific risks first and preserves a
working, small diagnostic while building toward application-level support.
