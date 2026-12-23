# Multi-queue ARP design

Status: implemented queue-zero, lock-free ARP transport for IPv4/Ethernet.
Two-queue TCP and cross-queue neighbor resolution, expiry, and re-resolution
are verified on isolated native-XDP/copy-mode veths, for on-link and gateway
neighbors. Transient inbox overflow recovery under TCP traffic and fatal
producer/consumer disconnection with live TCP/UDP flows are also verified.
See [MultiQueue.md](MultiQueue.md) for the overall worker/steering design.

## Problem and decision

Each queue owns a separate smoltcp interface and neighbor cache, but all workers
serve the same MAC/IP identity. TCP steering can deliver a connection to worker
1 while its ARP reply arrives on worker 0. Successful TCP steering alone does
not make the needed IP-to-MAC mapping available to every stack.

**Queue zero distributes bounded copies of received ARP replies over one
preallocated SPSC ring per other worker, not a shared neighbor database.**
Each stack learns through its normal Ethernet/ARP receive path.
There is no private smoltcp cache mutation, permanent neighbor entry, or
fabricated reply built from an out-of-band mapping.

```text
Peer ARP reply
      |
 RX queue 0 -> XdpDevice -> original RX token -> local smoltcp
                  |
                  +-> SPSC ring -> worker 1 -> local smoltcp
                  +-> SPSC ring -> worker 2 -> local smoltcp
                  +-> ...
```

All network ARP must arrive on queue zero. This is a deployment contract, not
a universal NIC/RSS guarantee; the library does not install hardware steering.
Recognizable Ethernet ARP on a nonzero participating queue fails explicitly
instead of silently violating the contract. Internal reply copies are allowed
on those workers. TCP state, UMEM ownership, and descriptors never move between
workers.

## Configuration and ownership

- [ArpFanout](../crates/xdp-net/src/arp.rs) creates one endpoint per supplied
  queue ID with `ArpFanout::new(&queue_ids)`. At least two distinct IDs are
  required, including queue zero; IDs need not be consecutive and zero need not
  be the first entry.
- Move each endpoint into its owning thread. Attach it using
  `XdpDevice::open_on_queue(...).with_arp_fanout(endpoint)` before constructing
  the smoltcp interface and reactor.
- The [device](../crates/xdp-net/src/device.rs) rejects a mismatched queue ID
  or replacement of an already attached endpoint. Socket construction separately
  validates the actual interface/queue binding.
- Every participating device must belong to the same intended interface/service
  identity and use the same local MAC/IP. This is a caller contract, not something
  the channel group validates.
- Queue zero owns the producer side of each ring and has no reply inbox. Every
  nonzero queue owns one consumer. A single shared consuming queue would divide
  replies between workers rather than deliver every reply to every stack.
- Each endpoint owns local counters. The coordinator passes configuration/control;
  it does not own a shared smoltcp interface or socket-set lock.

Single-queue devices do not need a fan-out endpoint. The optional Tokio
[`XdpApp` runner](../crates/xdp-net/src/app.rs) now configures ARP endpoints and
coordinates queue-local reactor lifetimes; detailed control/reporting fixtures
remain in test support.

## Receive path

### Packets from the network

1. Reserve the ordinary paired RX/TX tokens from the receiving queue.
2. Recognize Ethernet ARP and enforce the queue-zero contract before parsing
   the ARP payload. Only a structurally valid Ethernet/IPv4 ARP **reply** on
   queue zero is eligible for copying.
3. Copy the 14-byte Ethernet header and 28-byte ARP body into a fixed owned
   array, discarding Ethernet padding. Preserve the addresses and operation.
4. Push one copy to each nonzero worker's SPSC ring without waiting or allocating.
5. Deliver the original token to the receiving stack even when a full inbox
   drops a destination's copy; missing peers or wrong-queue ARP remain errors.
   The original frame returns to its own UMEM pool when its token is dropped.

Recognition is structural, not a declaration that the neighbor mapping is
acceptable. A structurally valid reply can be copied and then rejected by the
stack's normal Ethernet destination or ARP checks. On queue zero, non-replies
and malformed frames are not distributed; they remain on the ordinary local
receive path. On nonzero queues, Ethernet ARP is an error even if its payload
is malformed. Other Ethernet protocols retain their normal receive path.
This mechanism adds no ARP authentication or spoofing protection.

### Copies from queue zero

Each nonzero worker checks its copy inbox before network RX while its budget allows.
It first checks local TX capacity, then dequeues a copy and pairs it with a
normal reserved TX token. With no TX capacity, the copy stays queued.

A distinct copied-ARP RX token presents the bytes to the same smoltcp receive
path. It never passes through network-frame fan-out again. This prevents loops
without changing the wire packet or sharing an RX descriptor. An unused TX
reservation is recycled normally.

### Requests, discovery, and expiry

Do not fan out ARP requests: replaying a request on every stack would generate
duplicate replies. Queue zero handles the request and its ordinary
learning/reply behavior. Another worker with a cold or expired cache may issue
its own normal discovery; distribute the resulting peer reply.

Queue zero must keep polling for discovery and refresh to progress. Other
workers can continue traffic using valid cached neighbors while it is paused,
but cold-cache resolution depends on the ARP owner. An unexpected owner exit
fails the group rather than electing another producer.

Neighbor entries remain entirely stack-local and retain smoltcp's expiry rules.
There is no second cache with a separate TTL, no mapping snapshot for historical
replay, and no guarantee that all workers learn at exactly the same instant.
Copies carry no arrival timestamp; learning occurs when each stack processes
the reply. A worker requiring a mapping after its cache expires must resolve it
normally rather than revive a stored out-of-band entry.

## Bounds, backpressure, and errors

| Resource | Current bound |
| --- | --- |
| Inbox per nonzero worker | 16 replies; none on queue zero |
| Copied frame | 42 bytes |
| Copied ingress per nonzero worker's reactor round | At most 8 replies |
| Total ingress per reactor round | At most 16 packets |

The [reactor](../crates/xdp-net/src/runtime.rs) still advances maintenance,
egress, and timers each round. The copy budget prevents copied ARP from consuming
the entire ingress budget; it does not guarantee progress under TX exhaustion.

For N workers, N-1 independent rings have payload capacity
`(N-1) * 16 * 42` bytes, excluding ring/allocator metadata. Each eligible reply
generates N-1 copies. This replaces the previous N*(N-1) peer links with N-1
producer/consumer pairs; these are bounded resources, not scaling measurements.

The [rtrb](https://docs.rs/rtrb/0.3.6/rtrb/) rings are allocated during endpoint
construction. Their push/pop operations are lock-free and wait-free, and inline
42-byte frames require no steady-state transport allocation. Fan-out performs
one push per destination, without spinning for space. The lock-free claim is
for ARP transport, not the whole process: setup/teardown, error formatting,
test lifecycle/control channels, the executor, and kernel operations are outside
that guarantee. Test control channels remain standard-library bounded channels.
Each successful push also signals the destination through an atomic flag and
`AtomicWaker`. Waiting pollers register their waker before checking the flag;
busy workers don't register. These coalesced executor wakes are outside the
ring's lock-free guarantee; the ring retains the data.

A full inbox drops only that destination's copy and increments
`ArpStats::overflow`. Fan-out continues to other consumers, and queue zero still
processes the original frame. Existing queued copies remain ordered; no retry
queue, extra allocation, blocking send, or stale-mapping replay is added.
If a worker misses a required mapping, normal ARP discovery/backoff and TCP
retransmission can recover after pressure subsides, subject to socket deadlines.
Successful forwarding does not guarantee that every consumer received a copy;
the enqueue/drop counters expose partial delivery.

A disconnected required destination is still an explicit queue-specific error.
The producer checks consumer liveness when publishing a reply. A consumer drains
queued replies before reporting that queue zero has disconnected; abandonment
is checked before popping, with an acquire fence before the final queue read.
Worker supervision detects unexpected exits independently of ARP traffic.
Overflow discards are counted, not fatal or silent. There is no unbounded growth,
retry queue, or stale-mapping fallback.
Fan-out can reach some peers before another send fails; it is not transactional
and does not roll back previously enqueued copies.

The device stores errors encountered by smoltcp's infallible device traits and
surfaces them through `progress()`. The reactor returns the error and fails
pending socket I/O. XdpApp retains the failed device while stopping the group,
allows ready socket errors to be observed before callback cancellation, then
reclaims already queued TX without polling ARP again.
It validates socket/frame reclamation and descriptors after cancelling local
tasks, including on failure, and preserves both original and cleanup errors.
After all callbacks finish, remaining sockets are aborted and leftover local
tasks cancelled before TX recovery. Callbacks must await work they want completed
before returning; an individual callback finishing keeps its reactor alive for
the remaining workers. TX recovery and worker joining have no shutdown deadlines.
The blocking runner can wait indefinitely; it does not abort the process or
detach scoped worker threads. Caller-controlled cancellation requires dropping
the lower-level reactor future or aborting its spawned task, not dropping a
JoinHandle around the blocking runner.
The [runner implementation](../crates/xdp-net/src/app.rs) separates reactor
preparation, application lifecycle, and drain/validation. Worker orchestration
joins both futures and drops the LocalSet before validating reclaimed resources;
A single watched lifecycle state carries startup, shutdown, application
completion, stopped-worker counts, and failure. The main thread prepares shared
configuration, starts worker threads, broadcasts start, and joins them. Each
worker retains its device and awaits that same Tokio `watch` on its existing
runtime until all peers stop or the group fails; there is no separate worker-group
framework, sleep-based polling, or new runtime. Local tasks are cancelled and
resources validated before this wait. Failure notifications also release waiting
peers after partial startup or a panic. TCP and UDP port reservations remain independent.
This fail-stop policy applies to broken
worker/steering invariants, not transient inbox congestion. It does not establish
production overload resilience.

`ArpStats` reports successful destination enqueues (`forwarded`), dequeued copies
(`received`), copies dropped at full inboxes (`overflow`), and disconnection failures
(`disconnected`), and network ARP on nonzero queues (`unexpected_queue`).
Enqueue/dequeue counts are not counts of accepted neighbor
updates. They are available through the device and completed-round reactor
statistics.

## Startup and shutdown

Create all endpoints before any worker polls. Start workers with their own
device/interface/listener, acknowledge readiness, and start test clients only
after every worker is ready. Early external ingress/map publication still needs
production lifecycle review.

During normal shutdown, the narrow
[reactor-pause fixture](../crates/xdp-net-test/src/multi_queue/workers.rs) uses:

1. Broadcast Stop and stop new application work.
2. Drain connection tasks, sockets, and TX within bounded deadlines.
3. Have each stopped reactor retain its device/ARP endpoint and acknowledge
   Drained.
4. After every acknowledgment, broadcast Release, drop devices, and join.

Retaining endpoints until all reactors stop prevents ordinary shutdown from
appearing as an unexpected ARP-peer failure. TCP workers stop as a group.
Unexpected worker failure instead fails the group; there is no connection
migration, endpoint replacement, dynamic membership, or cache-history replay.

`XdpApp` enforces the same endpoint lifetime without exposing fixture messages.
Successful callbacks leave their reactors running until every callback finishes
or the group stops; completing the queue-zero callback does not remove its ARP
owner. Each stopped worker retains its device until all reactors have stopped.
The runner uses shared completion state rather than a user-visible Drained/
Release exchange. Callback errors/panics fail the group; requested shutdown
cancels unfinished application futures. The factory callback does not own the
device and must not stop its reactor independently of the group.

## Relationship to rust-dpdk-net

Both designs solve cross-queue neighbor discovery and feed ARP packets through
smoltcp rather than mutating its private neighbor cache. They are not equivalent
in state management or failure behavior.

| | rust-dpdk-net | This implementation |
| --- | --- | --- |
| Producer | Queue 0 updates a shared cache | Queue 0 forwards actual replies |
| Shared state | Persistent IP-to-MAC map with version counter | N-1 bounded SPSC rings |
| Ingestion | Construct replies from cached mappings | Preserve actual received reply bytes |
| Catch-up | Replay a shared-cache snapshot | Process queued replies or perform discovery |
| Injection pressure | Log and retry without advancing the cache version | Drop/count only the full destination's copy; normal discovery retries |

Comparison is based on rust-dpdk-net revision
`2e805f485185841c5acb7ad7ce549ff313d108f7`:
[shared cache](https://github.com/youyuanwu/rust-dpdk-net/blob/2e805f485185841c5acb7ad7ce549ff313d108f7/dpdk-net/src/device/arp_cache.rs)
and [device ingestion](https://github.com/youyuanwu/rust-dpdk-net/blob/2e805f485185841c5acb7ad7ce549ff313d108f7/dpdk-net/src/device/dpdk_device.rs).

## Observing queue placement

The [passive observer](../crates/xdp-net/examples/arp_rx_queues.rs) binds ordinary
AF_PACKET sockets to the requested interfaces and ARP EtherType. Each socket has
a classic BPF filter matching an RX-queue metadata bucket, with a separate
unrecorded bucket and an unexpected-value check. Filters apply only to the
observer's own sockets; nothing is attached to the interface's XDP hook and no
RSS, flow rule, promiscuity, or interface setting changes. CAP_NET_RAW/root is
required, and the program itself never transmits.

`SKF_AD_QUEUE` exposes `skb.queue_mapping`. Linux records RX queue q as q+1;
zero means no RX queue was recorded. The observer excludes outgoing packets,
decodes recorded queue IDs, counts ARP requests/replies, and checks capture
drops. An upper interface can expose packets originating on its accelerated
lower device; observations on both interfaces are not independent wire packets.

No observations or missing metadata do not prove queue zero. Even successful
observations establish only sampled skb-path behavior for the current
driver/configuration, not an installed steering contract. Packets consumed or
redirected by native XDP before skb creation are invisible to this observer.
Use a bounded sample with ordinary peer ARP traffic; do not attach a redirecting
test program or change management-interface steering just to measure placement.

## Evidence and remaining work

[Unprivileged ARP tests](../crates/xdp-net/src/arp.rs) cover queue-zero membership
and duplicate validation, ordered reply delivery to multiple consumers,
unexpected-queue requests/replies, counted overflow and recovery after drain,
continued delivery to other consumers, consumer loss, and draining after
producer loss. Normal-stack destination validation, learning, expiry, and
re-learning remain covered using controlled time.

[Two-queue TCP cases](../crates/xdp-net-test/tests/networking/multi_queue.rs) cover
worker-one cold-cache resolution with replies steered to queue zero, accounted
fan-out/consumption, eight concurrent exact 1 MiB transfers, paused-worker
isolation/recovery. Ordinary flow/ARP cases use XdpApp; the
[runner cases](../crates/xdp-net-test/tests/networking/app.rs) cover startup,
producer/consumer callback error/panic, and peer-controller panic after traffic.
The [ARP-focused cases](../crates/xdp-net-test/tests/networking/arp.rs) cover
overflow/retry recovery and the ingress contract. A real ARP request deliberately
steered to queue one fails XdpApp, retains
the cause in its returned error, and leaves no attachment.

The runner's on-link and routed-gateway expiry cases keep one TCP connection
open on each worker. Initial and cached exact 1 MiB exchanges establish normal
learning and reuse. Each worker then advances its own stack clock by 61 seconds,
beyond smoltcp's 60-second neighbor lifetime, and exchanges another exact 1 MiB
only after real wire ARP re-resolution. Queue one consumes the reply through
queue zero's normal fan-out. Expiry is serialized and copied replies are drained
before advancing the next worker, preventing the first refresh from masking the
second expiry. Wire request deltas and balanced fan-out/consumption are required.
The integration-only `test-util` hook changes timestamps, not cache contents;
TCP idle timeouts are disabled for these persistent test connections.

The live TCP overflow case pauses only queue one's copied ARP intake, not its
reactor or timers. It fills the 16-reply inbox with irrelevant replies and counts
four excess copies, then drops/counts a required peer reply. Queue zero continues
its exact 1 MiB transfer. After the inbox drains, a fresh wire ARP retry is required
before the controlled peer supplies another reply; queue one then completes its
own exact 1 MiB transfer. Final counters require 17 enqueues/consumed copies and
five drops, with no fatal ARP errors or leftover attachment. Only the isolated
peer's interface suppresses automatic ARP replies for this controlled sequence.

Four additional cases establish live flows on both queues, exchange sixteen
exact 4 KiB TCP or 1 KiB UDP echoes per worker, and acknowledge pending receive
I/O before fault injection. The integration-only `disconnect_arp_endpoint` hook
drops the actual producer or consumer ring half on the next reactor round,
without stopping that worker's device or synthesizing an error. Producer loss
is detected by queue one's normal empty-inbox read; consumer loss is detected
when queue zero receives a controlled wire ARP reply.

The detecting worker's pending receive naturally repolls with `BrokenPipe`,
the exact queue-specific cause, and one counted disconnection without overflow
or wrong-queue errors. The runner cancels the other callback, validates zero
sockets, TX reclamation, conserved RX ownership and valid descriptors, and joins
both workers with no remaining attachment within three seconds of injection.
These cases cover established flows awaiting input, not arbitrary-overload
resilience or RSS-aware active-open worker failure.

The [UDP server cases](../crates/xdp-net-test/tests/networking/udp.rs) reuse these
same endpoints without additional caches or fan-out logic. Queue one replies
from a cold cache before other flows begin, for both on-link and routed clients;
balanced queue-zero forwarding/queue-one consumption and gateway wire evidence
are required. UDP receive-inbox pressure drops only datagrams and does not stop
either reactor or the ARP owner.

Fixed-peer RSS-aware UDP clients also reuse these endpoints. Eight simultaneous
clients, four per worker, exchange more than 1 MiB each with on-link and routed
Linux peers. Connected sockets hash the remote UDP peer, not the gateway;
queue-zero ARP sharing and balanced producer/consumer counters remain required.
UDP has no delivery acknowledgment or retransmission: application receive
deadlines remain separate from neighbor discovery and group failure policy.

Still required: active-open failure under traffic and physical-NIC/RSS evidence.
This bounded recovery case is not arbitrary-overload or production scaling evidence.

ARP sharing does not solve active-open TCP ownership: ARP-sharing reactors
reject `connect` with `Unsupported` unless an RSS placement policy is explicitly
configured. Shared port reservations and RSS-aware reply placement are now
implemented, with deterministic veth active-open evidence rather than physical
RSS validation; see [RSS.md](RSS.md). IPv6 neighbor discovery,
general multicast/control distribution, VLAN parsing, and hardware performance
are outside this prototype.
