# Multi-queue AF_XDP design

Status: partially implemented. Explicit queue/mode selection, isolated two-queue
raw delivery, and queue-owning test workers are complete. Worker-local passive
TCP, bounded ARP-reply fan-out, and opt-in RSS-aware client ports are implemented.
Explicit fixed-port UDP servers also use these workers and ARP endpoints.
Fixed-peer UDP clients now have their own RSS policy and shared UDP reservations.
Active opens pass deterministic two-worker reply steering, not physical RSS.
The remaining active-open failure and readiness gates come before multi-queue
framework acceptance. Single-queue HTTP/1.1, HTTP/2 and axum through the separate
`xdp-net-http` crate and worker-local gRPC through `xdp-net-tonic` are verified
independently. Multi-queue tonic remains future acceptance work.
See [Design.md](Design.md) for the overall roadmap.
Shared-uplink filtering and address/attachment ownership are specified separately
in the proposed [same-NIC design](SameNic.md). Existing workers still require
dedicated interfaces; same-NIC support does not bypass the remaining gates here.

## Current evidence

The [raw and TCP integration cases](../crates/xdp-net-test/tests/networking/multi_queue.rs)
verify:

- Two queue-bound sockets with independent UMEMs, using explicit native veth
  XDP and AF_XDP copy mode. The original cases poll both on one test thread;
  worker cases create and drive them on distinct owning threads.
- Linux-peer `multiq` plus `skbedit queue_mapping` delivery to RX queues 0 and 1,
  with queue-count/mode readback and exact steering-filter packet deltas.
- 10,000 exact frames received and echoed per queue: 2,500 each of 60, 128,
  512, and 1514 bytes. TX completions and final frame ownership are checked,
  with no kernel drops or invalid descriptors in these paced phases.
- Fresh probes after swapping the two tagged streams' queue assignments.
- One program ID reused by both sockets; closing the original socket leaves
  the other functional, reopening preserves the program, and the final close
  leaves no attachment. Both creation/teardown orders are exercised.
- Unavailable/duplicate queues and conflicting XDP mode requests fail without
  breaking the surviving queue's traffic.
- Bounded typed worker control: readiness, prepared workloads, acknowledged
  pause/resume, snapshots, completion, and stop/join.
- 10,000 exact frames per worker. With eight frames queued on a paused worker,
  the other worker completes 10,000 transfers while the paused worker's
  polling/receive counters stay fixed, followed by complete queue recovery.
- Separate worker-local smoltcp interfaces/reactors/listeners share one IP/port.
  Eight simultaneous Linux connections, four per worker, each echo exactly
  1 MiB through 4 KiB socket buffers with stable source-tuple steering.
- Worker-one cold-cache resolution succeeds when ARP replies enter only queue
  zero; fan-out/consumption counts account for the bounded copies without loops.
- Paused-worker TCP isolation and successful queued-payload recovery through
  a narrow fixture. Ordinary flow/ARP tests and startup/error/panic cleanup use
  the public XdpApp runner. Startup failure before/after an earlier bind and
  error/panic in either callback leave no attachment; controller panic cleanup
  follows verified traffic on both queues and preserves the runner's error cause.
  Both reactors stop before either ARP endpoint is released during normal shutdown.
- Unprivileged tests exercise normal-stack Ethernet validation, neighbor
  learning/expiry/re-learning with controlled time, and explicit full/disconnected
  ARP inbox errors.

The [application cases](../crates/xdp-net-test/tests/networking/app.rs) additionally
verify eight simultaneous outbound connections, four per worker, each exchanging
exactly 1 MiB with Linux. An independent bit-by-bit reference hash determines
fixed TC reply rules installed/read back before SYNs. The allocator uses a
non-round-robin table, respects unique source ports, and both queues' rule
counters show actual traffic. An RSS query rejects unreported veth settings
without attaching XDP. Unit tests cover published hash vectors, eligibility and
occupancy, no eligible port, unsupported hash/transform settings, and cancellation
with reservation retention until cleanup.

On-link and routed-gateway neighbor expiry/re-resolution now pass on both
actual worker devices. Each keeps its TCP connection across initial/cached
1 MiB exchanges, a 61-second controlled stack-time advance, and a final exact
1 MiB exchange. Workers expire separately; wire request deltas prove fresh
resolution, and an acknowledged fan-out drain prevents the other worker's
refresh from masking expiry. Queue one learns through queue-zero replies.
Normal runner teardown verifies socket/frame/TX reclamation and no attachment.

This establishes deterministic virtual steering, worker-local passive/active TCP,
ARP sharing, and coordinated lifecycle behavior in the tested environment.
The [ARP-focused cases](../crates/xdp-net-test/tests/networking/arp.rs) also verify
transient inbox saturation/retry recovery under TCP traffic and fatal loss of
either ARP ring endpoint with live TCP/UDP flows. Pending receive I/O observes
queue-specific `BrokenPipe`; group cleanup validates sockets, frames, queued TX,
descriptors and no attachment within three seconds of injection.
It does not establish active-open worker failure, physical-NIC RSS, or performance scaling.

The [UDP cases](../crates/xdp-net-test/tests/networking/udp.rs) additionally verify
fixed-port server opt-in on both workers. Four simultaneous Linux flows, two per
worker, each exchange more than 1 MiB with exact datagram boundaries, payloads,
metadata, and per-flow ordering. Fixed UDP rules share the TCP test helper's
ARP steering, queue-action readback, and counters, with protocol 17 instead of 6.
Queue one replies from a cold cache before other traffic starts; balanced
fan-out/consumption proves normal queue-zero ARP sharing.

The same service works for off-subnet clients through an isolated gateway.
Independent capture checks UDP/IP lengths and checksums, gateway ARP, and
remote IP/gateway MAC destinations. A separate pressure case withholds queue
zero's UDP consumer, not its reactor: a one-slot RX inbox retains one datagram
and drops two more, queue one completes 1 MiB, and both queue-zero rounds and
post-drain delivery progress. Runner teardown checks sockets, frame ownership,
TX reclamation, descriptors, and no remaining attachment.

## Goal and scope

Run one userspace TCP service across multiple RX queues and worker threads,
with stable connection ownership and bounded, queue-local resources.

Start with two queues, one interface, one MAC, and one userspace IPv4 address
and listening port. Keep the address out of the Linux kernel configuration.
Support both passive accepts and active connects. Preserve the existing
single-queue API, generic-XDP/copy-mode tests, and hyper HTTP/1.1 behavior.

Not included: shared UMEM, connection migration, dynamic worker resizing, CPU affinity, jumbo frames,
hardware offloads, arbitrary-peer UDP clients, or zero-copy. Multi-queue correctness is not a
performance claim.

An optional [Tokio TCP/UDP bridge](../crates/xdp-net/src/bridge.rs) exposes channel/
byte-buffer-backed `Send` stream handles to external runtimes. Real sockets and
UMEM remain queue-local. Services bind on every selected worker; clients still
use native RSS-aware source ports. This is a copying compatibility path, not
connection migration or cross-queue packet forwarding. See the
[bridge usage and bounds](Reference.md#tcp-bridge-for-external-runtimes).
The shared control handle also offers single-queue UDP binds and fixed-peer
clients with native UDP-specific RSS selection. UDP receive overflow is counted
at the bridge, and peer metadata/filtering and datagram boundaries are preserved.
Ordinary multi-queue binds remain guarded; no merged UDP server or reply-routing
token is added. See [UDP bridge semantics](Reference.md#udp-bridge-for-external-runtimes).

### Opt-in UDP service contract

`UdpSocket::bind_server` permits the same fixed nonzero service port on every
worker; duplicate binds within a worker remain errors and TCP ports are separate.
Ordinary `UdpSocket::bind` still rejects ARP-sharing workers, even with RSS.
The explicit server API also works on one queue but never allocates an ephemeral
port. It reuses the existing interface, bounded socket buffers, reactor, ARP
sharing, gateway routing, and fail-stop group lifecycle.

The deployment must keep each UDP flow on its owning queue and steer all ARP to
the selected producer. Every selected receive queue needs a bound server. Replies must use
the socket/worker that received the request; DPDK-style `send_to` does not enforce
this contract with a token. Arbitrary outbound destinations can return to a
different worker, so server opt-in is not an RSS-aware client policy.
There is no cross-queue datagram forwarding, connection migration, shared UDP
socket, or implicit NIC reconfiguration. UDP-specific NIC hashing and physical
placement remain separate validation; TCP RSS parameters are insufficient.

### Fixed-peer UDP clients

`UdpSocket::connect` synchronously associates one peer without a handshake.
On ARP-sharing workers it requires a distinct `udp::RssConfig` through
`XdpApp::udp_client_rss` or `Reactor::with_udp_rss`. TCP and UDP reuse the same generic
RSS/port allocation implementation, with separate policy and registry types.
The UDP query/recheck reads IPv4 UDP fields; source address selection and a
shared exclusive UDP lease precede any datagram enqueue.

Connected sockets reject other destinations and filter receives by exact peer
IP/port with bounded work. Their leases release immediately on close/drop,
without TCP holds. Fixed UDP services are excluded; TCP port numbers are
independent. Ordinary UDP binds remain guarded, and UDP RSS does not enable
TCP connects. See [RSS.md](RSS.md#fixed-peer-udp-clients) for the deployment
contract and protocol-specific source links.

The UDP cases verify eight simultaneous clients, four per worker, each
exchanging more than 1 MiB with on-link and routed Linux peers. Independent
protocol-17 reverse rules, exact counters, endpoint/worker ownership, ARP
sharing, timer progress, and full cleanup are required. The routed UDP fixture
distinguishes remote-peer and gateway hashing. Physical-NIC RSS remains unproven.

## Relationship to DPDK RSS

On a physical NIC, both DPDK and AF_XDP can use the NIC's receive-side scaling
(RSS): a configured hash of packet header fields indexes an indirection table,
which selects an RX queue. It is not necessarily `hash % worker_count`.

The difference is access to the queues:

- DPDK uses a userspace driver to poll NIC queues.
- AF_XDP uses the Linux driver and an XDP program to redirect packets into
  userspace sockets bound to those queues.

RSS selects the ingress queue before XSKMAP redirection. An XSKMAP entry must
refer to a socket bound to that ingress device and queue. Changing the map
index cannot move a queue-zero packet to a queue-one socket. RSS is receive-side;
TX submission does not choose the worker that receives a reply.

Virtual-device tests can establish queue steering and ownership, but do not
establish physical-NIC RSS behavior. Neither RSS nor multi-queue implies
AF_XDP zero-copy or parallel processing of one TCP connection.

## Ownership model

```text
                         NIC RSS / verified ingress steering
                                      |
                             shared XDP program
                                      |
                       XSKMAP: ingress queue ID -> socket
                          /                       \
                     queue 0                   queue 1
                        |                         |
                 worker thread 0           worker thread 1
                 AF_XDP socket             AF_XDP socket
                 private UMEM              private UMEM
                 RX/TX/fill/completion     RX/TX/fill/completion
                 XdpDevice                 XdpDevice
                 smoltcp + Reactor         smoltcp + Reactor
                 local TCP application     local TCP application
```

An interface-level coordinator owns attachment and worker lifecycle, not
packet processing. Keep it internal unless callers need an explicit lifetime
handle; do not introduce a new workspace crate for it.

| Resource | Owner |
| --- | --- |
| XDP attachment, XSKMAP membership, startup/shutdown coordination | Interface coordinator, directly or through verified libxdp behavior |
| AF_XDP rings, UMEM, descriptors, RX/TX pools | One queue worker |
| smoltcp interface, socket set, reactor, listeners, streams | The same worker |
| A TCP connection's protocol state and application future | Its owning worker |
| Bounded copies of ARP replies | Selected producer owns one SPSC ring per other worker |
| Lifecycle messages | Explicit control channels, outside the lock-free transport claim |

Pass only thread-safe configuration and control endpoints into worker threads.
Construct the device, smoltcp interface, reactor, and application futures there.
The existing `Rc`/`RefCell` handles and streams remain `!Send`/`!Sync`.
Tokio workers use a local executor when spawning local tasks.

Keep the current frame-ownership state machine per queue. No raw descriptor,
borrowed packet token, or UMEM address crosses a worker boundary. No shared
socket-set lock or cross-worker TCP-packet forwarding is added.

Memory and socket capacity scale with worker count: each queue initially has
its own existing RX/TX pools and rings, and each reactor retains its socket cap.
Report these per-worker limits rather than implying the old single-worker cap
is a global bound.

## Queue selection and compatibility

[PacketSocket](../crates/xdp-net/src/lib.rs) and
[XdpDevice](../crates/xdp-net/src/device.rs) now expose explicit queue selection.
xsk-rs supplies the socket/ring bindings; it does not solve TCP ownership or
application coordination.

Implemented API:

- `PacketSocket::open(interface)` and `XdpDevice::open(interface)` retain the
  existing queue-zero generic-XDP/copy-mode behavior.
- `open_on_queue(interface, queue_id, mode)` accepts `XdpMode::Generic` or
  `XdpMode::Native`; both force AF_XDP copy mode. Native mode never falls back
  to generic. Existing attachments in the opposite mode are rejected, and
  the requested mode is verified through the kernel XDP query API.
- `ArpFanout::with_producer(&queue_ids, id)` creates one bounded endpoint per distinct queue.
  At least two queues, including the producer, are required. The selected queue owns
  N-1 lock-free SPSC producers and each other worker owns one consumer.
  `ArpFanout::new(&queue_ids)` retains queue zero as the default.
  Move each endpoint into its owner and attach it with
  `XdpDevice::with_arp_fanout(endpoint)` before constructing the interface/reactor.
  Queue mismatch or replacing an attached endpoint is an error.
- ARP-sharing reactors keep passive TCP unchanged but reject `TcpStream::connect`
  with `Unsupported` unless an RSS placement policy is explicitly configured.
  Shared-port reservations and RSS-aware selection are implemented; single-queue
  reactors retain their default connect support.
- `tcp::PortRegistry` coordinates exclusive outbound reservations and shared
  listener ports across queue workers. `Reactor::new_with_ports` accepts a clone
  for low-level groups; `XdpApp` shares one automatically. Use one registry for
  one interface/local IPv4 address and distinct queue IDs.
- `ReactorHandle::statistics()` snapshots completed rounds, frame ownership,
  packet counters, and ARP-copy counters without sharing the device.

The optional Tokio [`XdpApp` runner](../crates/xdp-net/src/app.rs) now owns
general worker lifecycle/orchestration. It calls a user factory once per queue
with a local reactor handle, actual queue ID, and shared shutdown handle; the
returned future need not be `Send`. It does not choose a server/client protocol.
All stacks are prepared before factories run, but listener readiness belongs to
the application. A completed application leaves its reactor serving ARP until
all applications finish or shutdown is requested. Normal completion waits for
socket closure; requested shutdown cancels unfinished futures and local tasks,
aborts sockets, drains TX, and joins workers. Devices are retained until every
reactor stops. Startup/worker errors and panics fail the group explicitly.

The [TCP echo server example](../crates/xdp-net/examples/tcp_echo_server.rs) uses this runner,
leaving Clap and signal handling outside the library. Only raw-worker and
reactor-pause/report fixtures remain test support; lifecycle cases use the public
runner instead of a separate TCP fault-control protocol. Callers must establish stable steering;
the library and example do not configure RSS or Linux flow rules. Early external
ingress/map-publication ownership still needs production review.

Further worker coordination must:

- Identify resources by interface and actual queue ID, not worker index.
  Configured queue IDs need not be consecutive.
- Reject duplicate, unavailable, or invalid queue selections. Never retry
  silently on queue zero or downgrade an explicitly requested XDP mode.

Whether standalone queue constructors delegate to an internal interface owner
depends on the attachment audit below. Do not expose unsafe descriptors or
require users to manage raw XSKMAP file descriptors.

## XDP attachment and socket lifecycle

The raw cases verify xsk-rs/libxdp program reuse and reference-counted teardown
for separate UMEMs on two queues. Worker startup intentionally serializes
construction through ready acknowledgments, avoiding concurrent initial
attachment; packet processing is independent once ready. Failure rollback is
tested. Review interface ownership boundaries before nonisolated deployment.
Do not assume the current
`UPDATE_IF_NOEXIST` flag alone provides multi-socket lifetime coordination.

Prefer the existing libxdp program and map management if they satisfy these
requirements. Otherwise, add the minimum explicit attachment/map owner and
disable per-socket automatic loading where necessary. A custom XDP program
does not automatically require a second loader such as Aya.

Required startup order:

1. Validate interface, queue selection, requested mode, and steering policy.
2. Establish attachment ownership without replacing an unrelated program.
3. Create and prime each worker's socket/pools; configure its stack and listener.
4. Publish queue-to-socket routing only for prepared workers. Coordinate a
   service-readiness barrier after every configured worker is ready.
5. On failure, roll back only resources created by this invocation, in reverse
   dependency order. A partially started service is not reported as ready.

If dependency-managed routing becomes active during socket construction, the
implementation must account for early ingress before the readiness barrier.
If it cannot safely do so, explicit map-publication control is required.

Normal shutdown stops new application work, closes/drains connections within
bounded deadlines, removes routing for a queue before releasing its socket,
and releases the attachment only after the last user has stopped. Preserve the
dependency's ring/UMEM lifetime requirements.

Initially, unexpected worker failure stops the service group explicitly; there
is no automatic flow reassignment. Removing one queue must not detach the
program while another still owns resources. Redirecting established traffic
to another independent stack would lose its TCP state, not recover it.

## TCP flow ownership

### Passive opens

Each worker listens on the same service address and port in its own stack.
The queue receiving the SYN selects the connection owner. All subsequent
packets for that connection must reach that worker until closure.

Freeze queue membership and steering configuration while connections are live.
Do not round-robin TCP packets or change RSS indirection to rebalance active
connections. There is no global accept queue or cross-thread stream handoff.
Applications run a listener/application instance on each worker.

### Active opens

Active opens require both nonconflicting local ports and verified reverse-tuple
placement on the initiating worker. Shared reservations and opt-in RSS-aware
selection are implemented, with deterministic two-worker veth evidence.
Without a placement policy, ARP-sharing reactors still reject `connect`;
single-queue defaults remain unchanged.

The dedicated [RSS-aware TCP active-open design](RSS.md) owns usage, allocation,
lease/hold-down lifecycle, Linux query requirements, deployment contracts, test
evidence, limitations, and the F-Stack comparison. Physical RSS and the remaining
active-open failure and readiness gates are still outstanding.

## ARP and neighbor caches

See the dedicated [ARP design](ARP.md) for receive-path details, resource bounds,
failure/lifecycle behavior, and the comparison with rust-dpdk-net.

All workers use the same local MAC/IP identity, but smoltcp neighbor caches are
independent. The deployment contract requires all network ARP on one selected
RX queue (zero by default); this is not a universal NIC/RSS guarantee. ARP on a consumer
fails explicitly. Neither assuming delivery to every worker nor prepopulating
permanent neighbor entries is valid.

The implemented prototype uses bounded ARP-reply fan-out:

1. Process an incoming ARP request only on the producer. Its local
   stack learns the sender and generates the normal reply.
2. Each worker may perform normal ARP discovery when its own cache needs it.
   The peer's ARP reply must arrive on the producer.
3. Deliver that reply to the producer's stack and send owned, bounded-size
   copies through one preallocated SPSC ring per other worker.
4. Feed copied replies through each stack's normal Ethernet/ARP receive path,
   retaining smoltcp validation and cache expiry. Mark internal copies so they
   are not fanned out again.

Fan out replies, not requests: replaying a request on every stack would generate
duplicate replies. A worker that did not learn from the original request can
issue its own discovery; distributing the resulting reply completes learning.
Do not synthesize replies from unvalidated requests or mutate private smoltcp
cache state. Unit tests establish normal reply ingestion, destination-MAC
validation, expiry, and re-learning using controlled stack time.

The [ARP endpoints](../crates/xdp-net/src/arp.rs) use `rtrb` lock-free/wait-free
push/pop operations with 16 fixed 42-byte Ethernet/IPv4 replies per consumer's
ring. The producer has no copy inbox. Only
well-formed ARP replies are copied; other packets remain on the ordinary
receive path. Copied replies use a distinct device RX token and are never
passed back to the fan-out path. Each reactor round can consume at most eight
copies, reserving the remainder of its 16-packet ingress budget for its queue.
Each copied RX token reserves a normal local TX token, preserving device
backpressure and the stack's receive validation.

ARP transport has no steady-state allocation or waiting for queue space.
Test lifecycle/control channels remain standard-library channels; they and the
executor/kernel are outside the ARP transport's lock-free guarantee. Copy work
has a per-reactor-round budget so ARP traffic cannot starve TCP or timers.
No waiting on another worker while holding packet tokens or stack borrows.
Return the original RX frame to its own pool after copying.

Full reply rings drop/count only that destination's copy and continue fan-out
and producer processing. A worker missing a reply uses normal discovery retries
after pressure subsides; there is no unbounded queue or cache-history fallback.
Disconnected required peers and unexpected-queue ARP still fail the service group
with queue-specific diagnostics. Record overflow, unexpected-queue, and fan-out
counters. Counted transient recovery is not a production overload guarantee.

ICMP echo can be handled by its receiving worker. Multicast, IPv6 neighbor
discovery, routing protocols, and general control-packet distribution are not
part of this IPv4 milestone.

## Test infrastructure

Use the existing [Rust integration target](../crates/xdp-net-test/tests/networking/main.rs)
and support library, built unprivileged and executed from the nextest archive.
There is no new smoke crate, Python harness, global requirement registry, or
test-generation macro.

The raw ingress/lifecycle and worker fixtures are implemented. They create a
two-queue veth pair inside one isolated namespace and send from a Linux
AF_PACKET socket. Tests either poll both AF_XDP sockets on the test thread or
use a distinct owning thread per queue. The two-namespace TCP topology and
worker-local stack setup are also implemented for passive opens. Active opens
use explicit reply rules and RSS-aware port selection; physical RSS placement
and active-open failure under traffic remain separate gates. Neighbor expiry and
re-resolution now pass for on-link and gateway peers. A controlled live-traffic
case also verifies a full inbox, five counted drops including a required reply,
queue-zero TCP progress, fresh queue-one ARP retry, exact 1 MiB on both queues,
and complete runner cleanup.

The current helper contract is:

1. `sender()` installs and verifies the peer's two-band `multiq` qdisc, adds the
   initial queue-zero filter, and opens an AF_PACKET socket on `xdp-tx`.
   It configures the peer but does not send traffic.
2. `steer(queue)` replaces the fixture's match-all filter between completed
   phases. Every subsequent peer packet uses that TX queue; there is no RSS
   hash or per-flow classification in the raw proof.
3. `probe(...)` sends paced tagged frames, polls both queue-bound sockets,
   rejects delivery on the wrong queue, and verifies exact replies, steering
   counter deltas, TX completions, and recovered frame ownership.
4. `program_id()` checks the native attachment identity, which may be libxdp's
   dispatcher. Stable identity and successful survivor traffic together
   demonstrate attachment reuse; final absence demonstrates detach.

The fixture owns namespace/link/qdisc cleanup; the raw socket owns only its
file descriptor. These helpers are test infrastructure, not an application API.

### Raw worker fixture (implemented)

The [worker helper](../crates/xdp-net-test/src/multi_queue/workers.rs) creates
two threads. Each enters the fixture namespace and creates its socket, UMEM,
and packet verifier there. Neither sockets nor descriptors are handed across
threads. Startup returns only after both ready acknowledgments; it does not
race two libxdp program constructors.

Each worker has a four-entry command channel and a one-entry response channel.
The controller issues one command at a time per worker. Messages are typed:

- Prepare installs the tagged transfer verifier before the peer sends data.
- Pause acknowledges that RX consumption and ring progress have stopped.
  Resume acknowledges that progress is enabled again.
- Snapshot returns queue/thread identity, pause state, polling rounds,
  counters, and frame ownership from the owning thread.
- Finish waits for all prepared frames and TX completions, verifies recovered
  ownership, and releases the phase verifier.
- Stop drains pending TX and RX ownership, then returns a final report through
  a joined thread. Stopping one worker leaves the other usable.

`PeerTraffic` shares the original probe's wire format and verifier. The test
thread controls sends and reply verification without touching worker UMEMs.
The isolation case sends a bounded window to an already-paused queue, changes
steering for the next sending phase, completes the other worker's transfer,
then resumes and verifies the queued replies. It does not redirect an active
TCP flow or claim simultaneous RSS-distributed TCP traffic.

Commands/replies and joins have three-second deadlines; raw transfers have
ten-second deadlines. An unexpected worker error signals the group to stop.
Shutdown broadcasts stop before joining and preserves all worker errors,
including ones already observed by the controller. RAII repeats cleanup on
error/panic paths. Application lifecycle failures are exercised through XdpApp
rather than a second TCP fixture's fault commands.
A thread that cannot be joined by its deadline aborts the
test process so the existing supervisor can sweep the namespace; it is never
silently detached.

Linux releases XSK pools through deferred kernel work. Joining workers closes
their userspace handles and verifies attachment teardown, but is not a promise
of immediate same-interface rebind. Startup fault cases therefore use fresh
test interfaces per injection, not arbitrary sleeps or retries that could hide
an occupied queue. Queue-bind failures remain normal errors.

### Public TCP runner tests and narrow pause fixture (implemented)

`multi_queue_tcp_topology` creates the two namespaces and two-queue veth pair.
`TcpSteering` installs fixed source/destination IP, TCP protocol, source-port,
and service-port matches on `client0`, with read-back queue actions and packet
counters. All ARP replies go to queue zero. Rules stay fixed while flows live.
`peer::connect_from` binds declared Linux source ports before connecting.

`Network::with_app` runs XdpApp in the server namespace while a Linux peer runs
in the client namespace. An RAII stop handle requests shutdown on peer errors
or panic, and normal error returns preserve both peer and runner causes.
This helper coordinates test execution; it does not create its own network stack.

The flow-affinity callback binds the same address/port on each owning worker,
checks four distinct expected TCP tuples and exact 1 MiB echoes per worker,
monitors its local timer heartbeat/gap, waits for socket reclamation, and reports
thread/queue identity plus ARP counters. The real packet wrong-queue ARP case also
uses XdpApp. Final worker teardown validates socket reclamation, frame ownership,
complete TX reclamation, and no invalid kernel descriptors inside XdpApp.
TCP may recover from drops; these tests do not promise arbitrary-load zero drops.

Only `Workers::start_tcp_pause` bypasses XdpApp, because deliberate reactor
pausing is not part of the public API. It serves one connection per queue and
reports accepted/closed bytes, a timer heartbeat, and queue/frame snapshots.
Pause acknowledges that reactor polling has stopped while control remains
responsive. Its Stop/Drained/Release exchange retains both ARP endpoints until
both reactors stop. It has no generic multi-flow application or fault-injection
commands. Startup/error/panic scenarios are consolidated in the public runner
tests, including unavailable first/later queues, callback error/panic on either
worker, and a peer-controller panic after traffic on both queues.

Independent capture uses a forced/read-back-verified 32 MiB socket receive
buffer, bypassing the host's lower `SO_RCVBUF` cap without changing any sysctl.
This is a fixed queue ceiling, not a preallocated payload archive. On shutdown
capture drains until a receive timeout, with a two-second overall drain bound,
and fails if any capture packets were dropped.

### Layout and fixture boundaries

| Location | Responsibility |
| --- | --- |
| Existing `src/lib.rs` topology/namespace helpers | Opt-in raw and two-namespace TCP two-queue setup; retain current single-queue behavior |
| Existing `src/multi_queue.rs`, `src/multi_queue/workers.rs`, and `src/multi_queue/tcp.rs` | Steering, raw verification/worker controls, and a single-connection TCP reactor-pause fixture |
| Existing `src/peer.rs` and `src/capture.rs` helpers | Linux peers, namespace-local steering/impairment, and independent wire validation |
| Existing `tests/networking/multi_queue.rs`, `tests/networking/arp.rs`, and `tests/networking/app.rs` | Public-runner TCP/ARP workloads and lifecycle; separate raw/pause manipulation tests |
| Existing `xtask` and nextest integration profile | Archive build, privilege choice, serial case execution, deadlines, and invocation cleanup |

These are modules in existing crates, not new binaries or a generic fixture
framework. Preserve the `networking` target and its `integration` feature gate.
`multi_queue::ingress_queues` and `multi_queue::socket_lifecycle` are ordinary,
individually selectable tests. `multi_queue::tcp_flow_affinity` is also an implemented ordinary case,
not a parameter-dispatch entry.

### Isolated virtual topology

```text
Client namespace                         Server namespace
Linux TCP/IP, 192.0.2.1/24                smoltcp only, 192.0.2.2/24

kernel peer sockets
       |
client0: two TX/RX queues  <-- veth -->  server0: two TX/RX queues
       |                                  +-- RX 0 -> socket/UMEM/worker 0
test-owned egress steering                 +-- RX 1 -> socket/UMEM/worker 1
```

Create both namespaces and the multi-queue veth pair inside the fixture.
Do not assign the server IP to Linux. Disable and read back TX checksum,
TSO, GSO, and GRO settings on both test endpoints, as in the existing TCP
fixture. Record configured and effective queue counts and XDP/bind modes.

The verified raw steering mechanism is a peer-side multi-queue qdisc with
`tc skbedit queue_mapping`, selecting queues by controlled TCP tuples or tagged
raw traffic in the implemented fixtures. The raw proof steers each completed
tagged phase before starting the next one. Verify qdisc/filter configuration
and counters after installation.
This changes the Linux peer's transmit selection, not the XSKMAP destination;
the veth driver must actually deliver it to the desired peer RX queue.

The raw fixture explicitly requests driver/native XDP with AF_XDP copy mode.
Generic-XDP queue-one steering has not been established by this proof; do not
silently try different modes until a case passes. Existing generic/copy
single-queue cases remain unchanged. Native veth operation is not evidence
of native physical-NIC operation.

Keep the steering policy deterministic:

- For passive opens, bind Linux clients to known source ports and map different
  flows to RX queues 0 and 1 while retaining one server IP/listening port.
  Add a small peer helper using the existing socket facilities if explicit
  source binding is needed; the TCP implementation remains Linux's.
- For active opens, install the declared reverse-tuple/port steering policy
  before SYN transmission. Do not repair routing after observing a misplaced
  reply or bypass the runtime's port-ownership logic.
- Steer ARP replies deliberately onto queue 0 while a connection on worker 1
  needs resolution. Require observable fan-out and successful worker-1 traffic.

All qdiscs and filters belong to the test namespaces. Apply impairment on
Linux-peer egress, not an assumed AF_XDP server-egress qdisc path.

### First gate: prove real two-queue ingress

Before full TCP-worker orchestration, run a small raw-packet spike using the
existing AF_XDP bindings, then retain it as an integration case:

1. Bind two sockets to explicit queue IDs with separate UMEMs and prime both
   fill rings. Report the interface, bound queues, and effective modes.
2. Send distinguishable, sequence-tagged traffic intended for queue 0 and
   queue 1. Require each socket to receive its intended packets, not merely
   report a successful bind or worker readiness.
3. Cross-check bound socket identities and per-queue receive counts against
   the declared steering policy. Where XDP/driver counters are used, key them
   by actual ingress queue, not the XSKMAP slot or CPU ID.
4. Swap the steering assignments and send fresh raw probes to demonstrate
   that queue selection changes observed delivery. Never move an established
   TCP flow between workers for this check.
5. Reclaim submitted TX frames and verify each queue's independent RX/TX
   ownership before destroying the fixture.

Treat an empty second queue, unavailable mode, or steering failure as a failed
case with setup/counter diagnostics. Do not loop over arbitrarily many random
connections until one happens to make the test pass.

If veth cannot meet this gate, use a suitable isolated virtual device or an
explicitly approved dedicated NIC with an independent peer. Do not silently
fall back to one queue, turn the case into a passing skip, or modify management
interfaces. The probe is an actual selected test, not a global capability check.

### Worker coordination and evidence

Extend the existing typed-control pattern rather than parsing worker stdout.
Each worker enters the server namespace on its own thread, constructs its
local stack, binds its listener, and reports readiness with its actual queue ID.
Start clients only after every configured worker is ready.

Use bounded control messages for starting a workload, pausing/resuming queue
consumption, injecting a startup/worker failure, and requesting shutdown.
A pause/resume action needs an acknowledgment before the test checks pressure
or progress; a fixed sleep is not proof that the worker reached that state.
Every receive/join phase has a finite deadline, and an early worker exit fails
the case with its error and queue identity.

Per-worker final reports include:

- Queue ID, worker identity, and requested/effective XDP and bind modes.
- RX/TX/completion and kernel invalid-descriptor/drop counters, plus final
  frame ownership and socket count.
- Accepted/closed/reset connection counts and exact transferred-byte counts.
- Bounded per-flow records: TCP tuple, owning worker/queue, and packet counts.
- ARP fan-out/consumption/overflow counts and independent heartbeat progress.

An AF_PACKET capture still validates Ethernet sizes, checksums, ARP exchanges,
TCP flow control, and retransmission evidence. It does not by itself identify
the AF_XDP receive queue. Correlate its tuples with queue-bound socket reports;
do not infer flow ownership from payload bytes, scheduling CPU, or aggregate
interface packet counts.

Bound flow records to the scenario's known connections and aggregate counters
instead of storing every packet. Capture loss, missing worker reports, or
incomplete tuple evidence is a failure, not a partial pass.

### Cleanup and deadlines

The fixture owns namespace guards, links, steering rules, capture, peer tasks,
and the worker group. On success or failure, stop peers, close/drain workers
within their deadlines, unpublish queue routing, join workers, finish capture,
restore the calling thread's original namespace, and remove owned namespaces.
Use RAII on error/panic paths and preserve both workload and cleanup errors.

Keep namespace names under the existing `RUST_XDP_TEST_RUN` invocation prefix.
The existing supervisor can then sweep only those namespaces after termination
when destructors cannot run. A panic-cleanup case must exercise the multi-worker
fixture, and partial-startup failure must leave neither a live worker nor a
program detached from another live queue.

Cases must fit the current integration deadlines: two 30-second slow periods
with a 10-second termination grace, inside the runner's 180-second overall
deadline. Split long scenarios rather than increasing all test timeouts.
Control-message timeouts must expire early enough for bounded cleanup.

### Unit tests versus physical RSS tests

Use focused unprivileged tests for new queue-selection validation, port
ownership, and ARP-copy loop/overflow handling. These complement, but never
replace, actual two-queue packet and kernel-TCP tests.

Physical RSS verification is a separate future opt-in path requiring an
explicitly approved interface and independent peer. The default archive never
selects a physical NIC automatically. Read back the RSS key/hash fields and
indirection table where supported, generate distinct tuples, and correlate
observed queue/flow ownership with that configuration. Retain the same payload,
ARP, active-open, and cleanup assertions.

Virtual deterministic steering proves software ownership; hardware RSS needs
physical-NIC evidence. Neither is a throughput benchmark.

### Acceptance gates

The infrastructure must support the following cases:

| Gate | Required evidence |
| --- | --- |
| Two live queues | Packets received on both configured queue IDs with separate workers and UMEMs |
| Raw ownership | At least 10,000 sequence-tagged frames received per queue, with exact payloads, pressure/recovery, and separate final frame accounting |
| Shared TCP service | At least eight concurrent flows to the same IP/port, including successful flows on each worker, stable tuple ownership, and exact 1 MiB transfers through smaller socket buffers |
| Active opens | Linux-server interoperability from each worker, correct reverse steering, cancellation, and nonconflicting local ports |
| Neighbors | Dynamic cold-cache resolution and expiry/re-resolution on every worker, including a reply received on a queue other than the worker needing it |
| Isolation and progress | Pressure on one queue does not stop another worker's traffic or timers; all queues retain bounded resources |
| Lifecycle | Invalid/duplicate queue failure, injected partial-startup failure, worker failure, and bounded cleanup without detaching another live queue's program |
| Control saturation | Bounded ARP inbox and round budget; overflow is counted and recovers through discovery while TCP progresses; actual endpoint loss wakes pending TCP/UDP I/O and fails the group with bounded cleanup |
| Regression | Existing single-queue raw, async TCP, HTTP/1.1, and panic-cleanup cases continue to pass |

Final success requires per-worker socket reclamation, complete TX-buffer
reclamation, RX ownership conservation, and no invalid descriptors or leaked
test-owned namespaces/programs. Pace loss-free raw phases according to pool
capacity; do not claim arbitrary-overload losslessness.

Keep finite test and process deadlines. Neighbor-expiry tests must exercise
actual stack expiry, using controlled stack time where needed rather than
turning the integration suite into an unbounded sleep.

## Implementation sequence

1. Completed for the raw proof: two-queue ingress in the isolated environment,
   with dependency-managed program reuse and teardown verified sequentially.
2. Completed: explicit queue/mode selection and tested multi-socket lifecycle
   behavior, preserving the queue-zero constructors.
3. Completed for raw packets: two queue-owning threads, bounded typed control,
   pause/resume isolation, final per-worker accounting, and failure cleanup.
4. Completed for passive TCP: worker-local smoltcp/reactors, bounded ARP-reply
   fan-out, stable shared-address/port flow ownership, pause/resume isolation,
   startup/error/panic cleanup, and a group drain/release barrier.
   Shared port reservations and opt-in RSS-aware active opens now pass eight
   simultaneous Linux-peer connections with deterministic reverse steering.
5. Fatal producer/consumer ARP disconnection now passes with live TCP/UDP flows.
   Complete active-open failure-under-traffic and readiness/map-publication gates
   before multi-queue framework acceptance. Single-queue HTTP/1.1, HTTP/2 and
   axum and worker-local gRPC proofs do not replace those ownership gates.
6. Separately validate native-NIC RSS and benchmark scaling. Report throughput,
   latency, CPU including idle use, memory, and drops against a matched
   single-queue/kernel baseline.

Remaining questions include physical RSS validation and active-open failure under
traffic.
Production readiness/map-publication ownership still needs review beyond the
fixture's clients-after-readiness ordering. Do not paper over these with fallback behavior or
add unrelated abstractions to anticipate them.

## References

- [Linux AF_XDP and XSKMAP](https://docs.kernel.org/networking/af_xdp.html#xskmap-bpf-map-type-xskmap)
- [Linux RSS and indirection tables](https://docs.kernel.org/networking/scaling.html#rss-receive-side-scaling)
- [tc skbedit queue mapping](https://man7.org/linux/man-pages/man8/tc-skbedit.8.html)
- [Linux veth driver](https://github.com/torvalds/linux/blob/master/drivers/net/veth.c)
- [Existing packet ownership and async design](Design.md)
