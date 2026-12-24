# Design: AF_XDP-backed async networking

Status: owned packet queues, sustained raw-I/O verification, smoltcp TCP/IP,
a cooperative reactor with thread-local futures-io TCP and async IPv4 UDP, and
HTTP/1.1, HTTP/2, and single-queue axum through the separate `xdp-net-http`
crate and published `http-local` are implemented.
Explicit queue selection, native-veth/copy-mode two-queue raw delivery, and
queue-owning workers are also implemented. Two-queue passive TCP now verifies a
shared address/port, stable flow ownership, and bounded ARP-reply sharing.
Opt-in fixed-port UDP servers now verify two-worker flow ownership, ARP/gateway
reuse, and receive-pressure isolation with deterministic UDP steering.
Fixed-peer UDP clients now reuse typed RSS/port allocation with UDP-specific
querying, peer-filtered receive, and two-worker routed/on-link acceptance.
RSS-aware multi-queue active opens are implemented and verified with explicit
veth reply steering, not physical RSS. Remaining control/failure gates and
multi-queue framework acceptance are separate from the single-queue axum proof.
Worker-local HTTP pooling is implemented with Hyper-util-style idle defaults.
Optional OpenSSL TLS clients/servers now run on the existing worker runtimes,
including HTTPS pooling, HTTP/2 ALPN and cancellation. The separate
`xdp-net-tonic` crate now verifies worker-local unary and all streaming gRPC
shapes, status/metadata, cancellation, TLS and graceful drain against Linux
tonic peers. Multi-queue framework acceptance remains follow-up work.
The dedicated [multi-queue design](MultiQueue.md) defines the proposed
ownership, steering, control-plane, lifecycle, and acceptance gates.
The proposed [same-NIC design](SameNic.md) adds a separate userspace IP,
selective redirection, and explicit attachment/publication ownership so Linux
can retain unrelated traffic. Shared-uplink operation is not implemented.

## Objective

Build an AF_XDP-backed Rust networking library with capabilities similar to
[rust-dpdk-net](https://github.com/youyuanwu/rust-dpdk-net):

- A userspace TCP/IP stack using smoltcp.
- Async TCP listeners and streams.
- Integration with Tokio, hyper, axum, and tonic.
- Multi-queue, queue-per-worker TCP scaling with independent framework acceptance.
- Async IPv4 UDP, opt-in multi-queue fixed-port servers, and fixed-peer
  RSS-aware clients; arbitrary-peer multi-queue clients remain separate.

Replace the DPDK packet-I/O backend, not the TCP/IP stack. Functional parity and
performance parity are separate goals. AF_XDP still involves kernel execution;
copy mode also copies packet data between kernel buffers and UMEM. Neither
native XDP nor AF_XDP zero-copy implies application-level zero-copy.

Async userspace TCP now communicates with an ordinary
Linux peer over isolated veths. HTTP/1.1, HTTP/2, and axum now work on Tokio LocalSet;
multi-queue passive TCP and opt-in RSS-aware clients now work too, with
deterministic virtual steering. The next steps are the remaining control/failure
gates and physical-NIC reply-placement validation.
Keep the single-queue HTTP/axum tests as regression gates while completing
those multi-queue gates.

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
[async TCP helpers](../crates/xdp-net-test/src/async_tcp.rs), and
[kernel-peer Rust cases](../crates/xdp-net-test/tests/networking/async_tcp.rs) additionally demonstrate:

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
and write-half shutdown. The core library has no mandatory Tokio dependency or
custom Tokio I/O implementation. The optional `tokio` feature provides a general
[`XdpApp` runner](../crates/xdp-net/src/app.rs), not a different socket API. The
[HTTP helpers](../crates/xdp-net-test/src/http.rs) use the public
[`xdp-net-http`](../crates/xdp-net-http) adapters over published `http-local`
with native futures-I/O streams, the reactor, and connection tasks on one LocalSet:

- Multiple requests on one persistent connection, including empty and exact
  1 MiB request/response bodies with 4 KiB TCP buffers.
- A paused Linux reader with captured zero-window flow control and recovery.
- A client write-half FIN before reading the final response, followed by
  server EOF and complete socket/frame reclamation.
- Eight concurrent Linux clients with exact 64 KiB responses.
- A single-queue axum POST route with persistent requests, empty and 1 MiB
  bodies, captured backpressure, and client write-half FIN. An independent HTTP
  shutdown signal starts draining while a handler is blocked; the exact response
  completes and native sockets are reclaimed before the XdpApp callback returns.
- Native HTTP/1.1 client connections and one-shot requests, with independent
  Linux validation of path/query, Host, body framing, exact bytes, and pressure.
- Native HTTP/2 multiplexing with streaming `!Send` request bodies to a Linux
  Hyper server. A third cancelled stream is observed without disrupting the
  two successful requests.
- Axum HTTP/2 streaming responses to an independent Linux Hyper client.
  Two requests must reach the service before either completes, proving actual
  concurrent streams on one TCP connection.

HTTP/1.1 server peers use ordinary Linux TCP sockets and validate status,
framing, and response bytes independently of Hyper. HTTP/2 peers use standard
Tokio TCP and Hyper without the local adapters. The existing timer-fairness and
ownership gates cover the two plain HTTP scenarios. The axum case retains the
socket/frame ownership gates through XdpApp. `http-local` owns local connection
tasks and joins them on graceful shutdown; connection errors are logged and
isolated, while accept errors and task panics stop the server.

These are functional tests, not evidence of physical-NIC native-XDP operation,
zero-copy, low idle CPU consumption, multi-queue framework compatibility, or
performance parity.

The [multi-queue raw cases](../crates/xdp-net-test/tests/networking/multi_queue.rs)
now demonstrate native veth XDP and copy-mode reception on two actual queue-bound
sockets with separate UMEMs. Each receives and echoes 10,000 exact frames,
followed by swapped steering assignments. Program identity and traffic survive
closing/reopening either queue, and the final close removes the attachment.
The original cases poll both queues on one thread. Additional cases now create
and drive each socket/UMEM on its own worker thread, verify exact transfers and
paused-worker isolation/recovery. Public-runner startup/error/panic cases replace
the earlier duplicate TCP-worker lifecycle tests.
Typed bounded control and joined final reports preserve queue-local ownership.
Separate cases now run worker-local reactors/listeners on the same address/port:
eight concurrent Linux flows transfer exactly 1 MiB each with stable tuple
ownership. ARP replies entering queue zero unblock worker one's neighbor
resolution through bounded normal-stack ingestion. Paused-worker TCP isolation,
startup rollback and failure/panic cleanup use XdpApp. A low-level
single-connection fixture remains solely for acknowledged reactor pausing.
Successful public-runner teardown checks frame/socket ownership and invalid
descriptors directly instead of depending on fixture-only final reports.
Unprivileged tests verify reply validation, counted overflow/recovery, fatal
disconnect errors, and normal neighbor learning/expiry/re-learning with controlled time.
End-to-end on-link/gateway neighbor expiry and re-resolution now pass on both
worker devices with persistent connections, fresh wire ARP requests, and
controlled stack time rather than long sleeps. The
[ARP-focused cases](../crates/xdp-net-test/tests/networking/arp.rs) verify transient inbox overflow recovery
also passes with live TCP: copies are dropped/countable, queue zero progresses,
and queue one retries discovery before completing its transfer. Four additional
TCP/UDP cases drop actual producer/consumer ARP endpoints with established flows
and pending receive I/O. Queue-specific `BrokenPipe` wakeups, bounded group
shutdown, socket/frame/TX reclamation and no attachment are required.
Active-open failure-under-traffic and readiness/map-publication gates remain;
these tests do not establish physical-NIC RSS. See [MultiQueue.md](MultiQueue.md) for scope.

Optional `XdpApp::gateway` installs an IPv4 default route in every worker's
smoltcp interface, without changing Linux routing or NIC configuration.
Isolated routed-peer cases verify off-subnet single-queue and RSS-aware
two-worker active opens, gateway ARP/Ethernet delivery, exact 1 MiB transfers,
and cleanup. A configured default route does not replace directly connected
delivery or the RSS deployment contract. See [gateway routing](Reference.md#gateway-routing).

ARP sharing requires one selected producer (default queue zero) and one preallocated
lock-free SPSC ring per other worker, rather than a channel mesh. Unexpected-queue ARP
fails the group; ordinary copied replies still use smoltcp validation/expiry.
This guarantee covers ARP transport, not lifecycle/control channels or the
executor/kernel. See the [ARP design](ARP.md).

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
namespaces, capture, impairment, and server threads. Test-local raw and
async TCP modules call `xdp-net` directly inside their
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

The next phase replicates this stack per queue, not per connection:

```text
Ingress flow steering
  +-- queue 0 -> socket + UMEM -> worker 0: reactor + smoltcp + local application
  +-- queue 1 -> socket + UMEM -> worker 1: reactor + smoltcp + local application
```

Each worker owns its buffers, TCP state, and executor. Streams and reactor
handles remain thread-local; do not make them `Send` or share a socket set
behind a lock. The initial multi-queue service uses one userspace IPv4 address
and listening port across workers, so flow ownership and ARP handling must
be established before calling this TCP scaling.

### Dependency and crate boundaries

- Optional `XdpApp` in `xdp-net` manages queue-local stacks and Tokio runtimes,
  passing `WorkerContext` to a user-supplied async factory. The factory can run
  servers, clients, or both; its future remains thread-local. The ARP producer's
  lifetime is independent of when its application returns. Once all callbacks
  return, remaining sockets are aborted and local tasks cancelled before TX
  recovery. Requested shutdown also cancels unfinished callbacks. Callbacks
  must await application work they want completed before returning.
  Signals and CLI parsing stay in the application.
  Stack startup is coordinated; listener readiness and external RSS/flow
  configuration remain caller responsibilities.
- Keep three workspace crates: `xdp-net` for the production library,
  `xdp-net-test` for reusable test infrastructure under `src/` and scenario
  steps/assertions in integration modules under `tests/networking/`, and `xtask` for nextest
  archive building and supervision. TCP tests exercise only the async socket API,
  without a backend selector or a separate synchronous stack-driving helper.
  There are no test-generation macros or scenario dispatchers. A small `main.rs` includes
  raw, harness, HTTP, async TCP, and multi-queue modules
  in one feature-gated `networking` test target. TCP scenario bodies live directly
  in their test module; helper functions are reserved for reused setup.
  Test helpers have no standalone CLI wrappers or stdin/stdout control path.
- Keep reusable packet I/O in `xdp-net` and add the smoltcp adapter there.
- The optional Tokio TCP/UDP bridge lives in `xdp-net`, keeps native sockets on
  their workers, and exposes bounded `Send` relay handles. Worker callbacks own
  command/listener/relay tasks; normal TCP port/RSS policy remains in the backend.
  TCP flush/half-close delegates to the native stream, and failure notification
  interrupts blocked relays without treating worker loss as EOF. The core has
  no mandatory Tokio or bridge dependency.
  Native accept errors, including OOM, terminate the bridge listener across all
  workers without automatically retrying; delivered streams remain independent.
  Reset/endpoint loss during handoff is a connection-specific accept error and
  does not stop the worker or listener.
  The shared `XdpBridge` registry/worker loop exposes bounded async `Send + Sync`
  UDP handles. UDP sends acknowledge native enqueue; receive overflow is counted
  without blocking native TX. Fixed-peer clients retain native filtering and
  UDP RSS; ordinary multi-queue binds remain unsupported.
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

The completed baseline uses one queue and one owning worker thread, generic
XDP, copy mode, a standard 1500-byte IP MTU, software checksums, and bounded
buffers. The next phase adds multiple queues and verified flow steering.
Shared UMEM between sockets, jumbo frames, multi-buffer packets, CPU affinity,
hardware offloads, and an OS-thread bridge remain outside that phase.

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

The standalone reactor and default runner poll continuously. The
[generic poller](../crates/xdp-net/src/runtime/polling.rs) owns the reactor
and uses [worker-local traits](../crates/xdp-net/src/runtime/notifier.rs)
for the clock, cancellable timers, and read readiness. Only waiting modes
register a descriptor. The [Tokio adapter](../crates/xdp-net/src/runtime/tokio.rs)
registers a duplicate AF_XDP descriptor before worker startup completes. A wake
checks the RX ring and clears cached readiness only after observing it empty;
the next round checks again before any further wait. Kernel kicks via
`XDP_USE_NEED_WAKEUP` are independent of this registration. TX writability
does not guarantee completion, so workers keep polling with outstanding TX
or buffered RX. A per-worker atomic flag and `AtomicWaker` retain a pending
notification across races with application I/O, shutdown, and ARP
forwarding. ARP endpoints share this signal directly, including when no
application runner is used. Bridge failure notification remains a separate
Tokio broadcast because several relays may be waiting at once.

Async sockets use smoltcp's send/receive wakers and expose
`futures_io::AsyncRead`/`AsyncWrite`. `flush()` waits for acknowledgment and
`close()` flushes before issuing write-half FIN, retaining the readable half.
Cancelled accept/read/write operations do not transfer additional data or
connections. Cancelled connects become aborted, reactor-owned closing sockets.
Applications adapt these streams with `tokio_util::compat::FuturesAsyncReadCompatExt`;
the wrapper's `poll_shutdown` delegates to the same write-half-close operation.
The separate `xdp-net-http` crate adapts native listeners and dialing to published
`http-local` for HTTP/1.1, HTTP/2 and optional axum on a LocalSet. Native TCP
options and automatic RSS/port allocation are unchanged. The separate
`xdp-net-tonic` crate reuses `http-local`'s Channel/routes and these HTTP/2
transports by default. Its optional `bridge` module adapts bounded TCP relays
to standard tonic transport on an application-owned runtime. The separate
`bridge-tls` feature implements `tonic-tls` traits for caller-configured TLS.

The reactor caps the socket set at 128 entries, including listener backlog,
active streams, and closing sockets. An accept reserves its replacement
before transferring a connection; exhaustion returns an explicit
`OutOfMemory` error without consuming it. TCP buffers default to 4 KiB per
direction and are individually capped at 1 MiB.

Dropped streams enter bounded graceful close, while cancelled connects and
dropped listeners abort. Closed sockets with a pending RST are retained until
smoltcp submits the reset. Graceful close uses the configured TCP timeout,
or ten seconds when TCP timeouts are disabled, so FIN retransmissions can back
off normally. Expiry logs and resets only that connection, preserving other
streams and its port reuse guard. Reset submission has a separate two-second
deadline; failure still stops the reactor rather than losing ownership.
Reactor-owned port leases remain reserved through socket cleanup. Completed
graceful-close paths retain the reuse guard even if TCP times out and submits
its reset within one egress poll, before cleanup observes the closed socket.
XdpApp shares one port registry across workers. The dedicated
[RSS-aware active-open design](RSS.md) owns the port
reservation, hold-down, and reply-placement contracts. TIME_WAIT sockets are
reaped early with a port reuse guard; full TIME_WAIT/2-MSL handling remains
production-readiness work.

The application normally drops listeners, closes/drops streams, and waits for
zero sockets before requesting shutdown. Shutdown with live sockets or a
reactor failure aborts them and wakes pending I/O with `BrokenPipe`.
`Reactor::run()` returns its device after TX draining without a deadline.
Cancelling the reactor future also wakes sockets, but cannot flush packets.
Drop that future directly or abort its spawned task; dropping a Tokio JoinHandle
does not cancel it. XdpApp's blocking scoped-thread runner has no shutdown
watchdog or forced thread cancellation and may wait indefinitely for completion.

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

### 5. Multi-queue TCP (in progress)

Complete this milestone before claiming multi-queue framework acceptance.
The single-queue axum proof does not satisfy those gates. Merely making the
queue ID configurable or binding two sockets is not sufficient.

The detailed proposal is in [MultiQueue.md](MultiQueue.md). Its sequence is:

1. Completed for the raw proof: two-queue ingress, explicit queue/mode selection,
   separate UMEMs, and libxdp program reuse/teardown in both creation orders.
2. Completed for raw workers: private queue ownership on separate threads,
   bounded startup/shutdown control, pause/resume isolation, and failure cleanup.
3. Completed for passive TCP: one smoltcp stack/reactor per worker, stable tuple
   ownership on a shared IP/port, bounded ARP-reply fan-out, pause/resume isolation,
   and joined drain/release shutdown. Shared outbound/listener port reservations
   and lifecycle-owned leases are implemented. Opt-in RSS-aware active opens now
   verify eight simultaneous Linux-peer connections through independently
   calculated TC reply rules. Unconfigured ARP-sharing reactors still reject
   connects; physical RSS placement remains a separate gate.
4. Pass per-queue raw/TCP, backpressure, neighbor-expiry, failure, and cleanup
   gates against an independent Linux peer. Preserve the single-queue and
   HTTP/1.1 regression cases.

The dedicated document owns the detailed acceptance criteria and unresolved
device/dependency questions. Virtual queue tests do not establish physical-NIC
RSS behavior or performance gains.

### 6. Framework integration

Add gates in increasing dependency order:

1. Completed: HTTP/1.1 request/response on Tokio LocalSet through `http-local`.
2. Completed for one queue: axum routing, persistent requests, backpressure,
   half-close, and graceful HTTP drain before XdpApp completion. Multi-queue
   axum and concurrent axum requests remain follow-up acceptance.
3. Completed for one queue: HTTP/2 native clients and axum servers, multiplexed
   streaming bodies, cancellation of an individual stream, and socket/frame
   cleanup against independent Linux peers. `xdp-net-http` exposes public
   HTTP/1.1/HTTP/2 client and server APIs with runnable examples.
4. Completed for one queue: tonic unary, client/server/bidirectional streaming,
   preserved status/metadata, peer-observed cancellation, and graceful drain
   through `xdp-net-tonic`. Generated clients/services interoperate with Linux
   native tonic transports in both directions, including explicitly supplied
   OpenSSL transports and `h2` ALPN. Socket/frame cleanup remains required.
   Standard tonic bridges also interoperate with Linux peers on one queue,
   with and without OpenSSL. Multi-queue gRPC remains a separate gate.

Worker-local pooling now preserves HTTP/1 body exclusivity and HTTP/2 shared
request/body ownership, including concurrent dial deduplication.
These lifetimes include uploads that continue after an early response completes.
Defaults match Hyper-util's 90-second idle timeout and unlimited idle entries per origin; there
is no separate live/global cap or cross-origin eviction. Native socket exhaustion
returns an error. Idle limits, disabled caching, expiry, closed-connection removal,
native exhaustion, cancellation, and clear/drop with active bodies are verified
against Linux peers. Native TCP timeout settings remain independent.

HTTP clients/pools now accept caller-supplied `Transport` connectors (including
`!Send` closures/futures/errors) and connected futures-I/O. Like Hyper-util, HTTP
does not own TLS or resolution policy. The native TCP constructors remain
conveniences. Servers accept application-supplied incoming connection streams.
Pool keys include scheme and authority, excluding path/query; separate pools
retain separate connector policies.

Optional tokio-openssl transport adapters preserve native ownership, verified
certificate names/SNI, and acknowledgment-based public flush/half-close behavior.
Applications explicitly pass `TlsTransport` into the ordinary client/pool
constructor and `tls::incoming` into the ordinary HTTP/axum server API. There
are no TLS fields or provider-specific branches in HTTP clients/pools.
HTTP/2 requires `h2` ALPN without fallback. Server handshakes have a caller-selected
nonzero concurrency bound, no default deadline, and log/isolate peer failures.
Native accept errors remain terminal. Dropping incoming cancels pending
handshakes during HTTP shutdown. Linux-peer gates cover certificate/name/ALPN
rejection, HTTPS reuse, both HTTP protocols, slow/bad-peer isolation, handshake
cancellation, actual ACK-blocked flush, and readable data after write EOF.

Check exact bodies, large bodies, backpressure, cancellation, and graceful
shutdown. Add arbitrary-peer UDP clients, QUIC, and HTTP/3 as separate follow-up
features, not prerequisites for the initial TCP milestone.

Single-queue UDP now uses the existing smoltcp interface/reactor, dynamic ARP,
and optional gateway. Its independent packet/byte bounds, datagram semantics,
immediate close/drop, and Linux-peer evidence are described in the
[usage reference](Reference.md#single-queue-udp). Explicit fixed-port servers additionally
opt in through `UdpSocket::bind_server` on every worker, retaining a documented
stable-steering/reply-ownership contract rather than a reply token. Two-worker
on-link/routed delivery and receive-pressure isolation now pass; see
[MultiQueue.md](MultiQueue.md#opt-in-udp-service-contract).
Fixed-peer clients separately use `UdpSocket::connect` with `XdpApp::udp_client_rss`;
the TCP/UDP policies and registries share implementation but remain distinct
types. On-link/routed eight-client tests match independent reverse rules and
Linux endpoints, while exact peer filtering preserves bounded receive work.
Ordinary multi-queue binds remain guarded. TCP RSS parameters are not evidence
of UDP reply placement; see [RSS.md](RSS.md#fixed-peer-udp-clients).

### 7. Native NIC operation

Use a dedicated interface or an explicitly approved test environment with an
independent peer. Do not attach the default redirect-all program to the
machine's management interface.

- Force driver/native XDP and AF_XDP copy mode, failing rather than silently
  falling back to generic mode.
- Verify ARP, TCP interoperability, and repeated attachment/cleanup.
- On a multi-queue NIC, verify actual RSS/steering, per-queue traffic, and
  stable flow ownership; do not infer these from virtual-device tests.
- For coexistence on an active interface, first implement selective XDP
  redirection for the userspace address and its required ARP traffic, with
  unrelated traffic taking `XDP_PASS`.
- Verify ordinary host networking remains functional.
- Treat zero-copy as a separate capability test; it is not advertised by this
  machine's current interfaces.

Custom XDP program loading and XSK map management become necessary for
selective dispatch. Decide on Aya versus libbpf/libxdp integration when that
requirement is implemented, rather than adding a second loader now.

### 8. Performance

Multi-queue correctness is an earlier gate, not a result of benchmarking.
Measure scaling only after per-flow ownership, ARP/neighbor handling, and
queue-local resource recovery have been verified.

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
3. Completed: ARP and TCP interoperability against the namespace-isolated Linux
   peer, including flow control and measured impairment. These scenarios now run
   only through the async socket API; the initial synchronous test backend was
   removed once its cases were covered by async tests.
4. Completed: the cooperative reactor and async socket layer, verified on Tokio
   LocalSet with the existing interoperability and packet ownership gates.
5. Completed: tokio-util compatibility and HTTP/1.1 through `http-local` on LocalSet,
   including keep-alive, large bodies, backpressure, half-close, and concurrency.
6. Completed for raw packets: explicit queue/mode selection, two native-veth RX
   queues with private UMEMs, verified steering swaps, and libxdp attachment
   reuse/teardown. Raw worker threads now also pass isolation and failure/cleanup
   gates. Worker-local passive TCP now passes shared-IP/port, flow ownership,
   ARP-sharing, isolation, and lifecycle tests. Shared port ownership is also
   implemented, along with opt-in RSS-aware client ports and read-only Linux
   RSS querying. Active opens pass deterministic two-worker reply steering.
   Next: the remaining control/failure gates and hardware RSS validation in
   [MultiQueue.md](MultiQueue.md).
7. Completed for one queue: public HTTP/1.1/HTTP/2 clients, axum routing,
   streaming bodies, cancellation, and graceful drain through `xdp-net-http`.
   Worker-local pooling and optional OpenSSL TLS are also verified.
   `xdp-net-tonic` now adds single-queue unary/streaming gRPC, cancellation,
   status/metadata and graceful drain over caller-supplied HTTP/2/TLS transports.
   Multi-queue framework acceptance remains
   independent of these single-queue protocol proofs.
8. Dedicated-NIC operation, hardware RSS validation, and measured performance
   scaling; an approved device may be needed earlier if virtual devices cannot
   exercise the multi-queue acceptance tests.

This sequence validates the AF_XDP-specific risks first and preserves the
raw-packet regression tests while building toward application-level support.
