# RSS-aware TCP and fixed-peer UDP clients

Status: shared port reservations, RSS-aware source-port selection, and read-only
Linux RSS querying are implemented. Active opens pass deterministic two-worker
veth reply steering, not physical-NIC RSS validation. Unconfigured ARP-sharing
reactors still reject TCP connects without a TCP policy. Fixed-peer UDP clients
use the same typed hashing/registry implementation with a separate UDP policy;
ordinary multi-queue UDP binds remain guarded.

See [MultiQueue.md](MultiQueue.md) for worker/queue ownership and the remaining
multi-queue acceptance gates, and [ARP.md](ARP.md) for ARP producer selection.

## Why port ownership is not enough

An outbound connection needs both a nonconflicting local port and stable
placement of its reverse tuple on the initiating worker. A SYN-ACK arriving on
another worker cannot find the connection's queue-local smoltcp state.
TX submission does not choose the reply's RX queue; XSKMAP redirection cannot
move packets between device RX queues.

The implemented path reserves only ports satisfying both conditions: the local
port is available in the group, and its reverse tuple maps to the initiating
queue. The smoltcp socket is configured to send a SYN only after reservation.

### Failure example: SYN-ACK on the wrong worker

Without RSS-aware source-port selection:

1. Worker 0 connects from `192.0.2.2:49152` to a remote server and owns the
   connection's TCP state.
2. The NIC hashes the returning SYN-ACK's reverse tuple and selects RX queue 1.
3. Worker 1 receives the packet but has no matching connection state. It may
   send a reset or drop the packet, causing connection failure or timeout.

Transmitting from worker 0 does not force replies to return to queue 0.
RSS-aware allocation instead chooses a source port whose reverse tuple maps
to worker 0, and reserves it before sending the SYN. All subsequent packets
must keep reaching that worker until the connection is cleaned up.

Related protections address different failure modes:

- Shared reservations prevent workers from allocating conflicting local ports.
- Lifecycle leases and hold-downs prevent premature reuse while sockets close
  or retained port ownership expires.
- RSS rechecks reject new connects when queried settings have changed. They do
  not protect existing connections from later reconfiguration; RSS and any
  overriding receive rules must remain stable throughout their lifetimes.

## Usage

After verifying reply placement on a dedicated NIC with an independent peer,
read its existing RSS configuration and opt in:

```rust
let rss = xdp_net::tcp::RssConfig::query("dedicated0")?;
let app = XdpApp::new("dedicated0", "192.0.2.2/24".parse()?)
    .queues([0, 1])
    .mode(XdpMode::Native)
    .tcp_active_open_rss(rss);
// app.run(...) uses the existing TcpStream::connect API on each worker.
```

Every queue referenced by the table must have a worker, and every configured
worker must appear in the table. Queue IDs need not be consecutive.
`XdpApp` shares one port registry automatically.

Low-level groups clone `tcp::PortRegistry` into
`Reactor::new_with_ports(...).with_rss(rss)?` on each queue, using one registry
for one interface/local IPv4 address. Configure RSS once, before creating TCP
sockets through the reactor handle.

`RssConfig::from_verified_parameters` supports externally verified equivalent
placement, including the isolated TC test fixture. It validates parameter shape,
not agreement with hardware; the caller must establish that inbound packets
follow the configured hash/table mapping. It is not a fallback for veth, which
does not expose native RSS.

Use a dedicated interface, never the host uplink. The userspace address must
remain unassigned to the kernel. This policy installs no NIC settings, steering
rules, routes, or gateway. Configure an optional userspace default gateway
separately with `XdpApp::gateway`; see [gateway routing](Reference.md#gateway-routing).
For routed traffic, hash the remote TCP/IP endpoints, not the gateway address.
ARP for the gateway must still enter the selected ARP queue (default zero).
Existing single-queue `connect` behavior remains unchanged without RSS opt-in.

## Port ownership and lifecycle

The [shared port registry](../crates/xdp-net/src/ports.rs) is an
`Arc<Mutex<...>>` shared by all XdpApp workers. The mutex is held only for
allocation/final release, never across an await or for packet I/O.

Outbound reservations are exclusive per local port, including across different
remote endpoints; tuple-based reuse is intentionally not implemented. Listening
ports can be shared by distinct queue IDs but cannot overlap outbound ports.
Duplicate listener binds on the same queue fail, including while accepted
connections from an earlier listener still own that port. The registry does
not coordinate ports with other processes or the kernel stack.

Reactor-owned socket entries retain reference-counted leases. Listener backlog,
replacement sockets, and accepted streams share their queue's listener lease.
Dropping a listener or cancelling a connect does not release reservations until
the reactor has cleaned up the corresponding sockets, including pending resets.
Setup failures unwind unused reservations immediately. Listener conflicts return
`AddrInUse`; no eligible free ephemeral port returns `AddrNotAvailable`.

Early-reaped TIME_WAIT sockets retain a ten-second port hold-down matching the
current smoltcp close delay. Reactor failure/shutdown also holds ports belonging
to non-listening open connections before aborting them. This is a reuse guard,
not full TIME_WAIT protocol handling or a production 2-MSL guarantee. Expired
hold-down entries are reclaimed lazily when allocating/binding that port.
Keep the registry alive across replacement reactors if those holds must survive.

## Reply placement and allocation

[`tcp::RssConfig`](../crates/xdp-net/src/rss.rs) predicts a reply queue from
the full remote-to-local IPv4 TCP tuple:

```text
remote IP, local IP, remote port, candidate local port
    -> Toeplitz hash
    -> table[hash & (table.len() - 1)]
    -> actual RX queue ID
```

The local IPv4 address is selected by smoltcp's destination-subnet-aware source
selection, not simply the interface's first address. The same selected address
is used for RSS hashing and the TCP socket, including on multi-address low-level
interfaces. Connections without RSS retain this source-selection behavior too.

It does not assume table entries are consecutive queue IDs or round-robin.
The allocator scans ports 49152..=65535 and atomically reserves an eligible,
unoccupied port in the existing shared registry. No eligible free port returns
`AddrNotAvailable` without adding a socket or retaining a reservation.
Precomputation and Toeplitz reverse calculation are later optimizations.
On validated RSS hardware this can avoid per-connection steering-rule installation.

An alternative deployment mechanism is explicit receive-flow steering installed
and verified before sending a SYN. The test fixture preinstalls equivalent reply
rules for its declared candidate ports; the library does not install such rules.
Do not add a generic steering framework before another supported mechanism is
proved. Disjoint port ranges alone do not prove reply placement, and an arbitrary
software `hash % worker_count` approximation is not acceptable.

## Linux query and deployment contract

[RssConfig::query](../crates/xdp-net/src/rss/linux.rs) uses read-only Linux
ethtool `GRXFH`/`GRSSH` ioctls for the default RSS context, not an external command.
It reads the enabled IPv4 TCP hash fields, hash function, input transformation,
full key, and indirection table.

The supported configuration requires:

- Toeplitz hashing with no input transformation.
- Exactly all four IPv4 TCP tuple fields; incomplete or extra fields are rejected.
- A readable key of 16..=4096 bytes.
- A nonempty power-of-two table of 1..=65536 entries.
- NIC indexing by the low hash bits, as shown above.
- No overriding receive-flow rule or alternate RSS context changing placement.

Missing or unsupported information fails explicitly; no key or table is guessed.
The query retains a socket in its creation network namespace. Its namespace
identity and interface index must match the bound AF_XDP device, so a same-named
interface in another namespace cannot supply that device's RSS policy.
The full key/table and interface index are requeried through the retained socket
before each connect. Rechecks still target the original namespace if the calling
thread switches namespaces; they do not change the thread's namespace.
Replaced/missing interfaces, changed settings, and read failures prevent a new
connection before reservation or SYN.

Keep the configuration stable throughout connections and retained ownership.
Rechecking before connects is not ongoing monitoring or an atomic lock against
external reconfiguration, and does not migrate existing connections.
A successful query is not physical placement verification: validate actual
SYN-ACK/data delivery against an independent peer before deployment.
ARP placement on the selected producer remains a separate prerequisite.

Unsupported multi-queue placement returns an explicit error. The default
active-open guard remains; explicit RSS policy configuration enables the
implemented selection path. Do not silently downgrade to unverified placement.

## Fixed-peer UDP clients

```rust
let udp_rss = xdp_net::udp::RssConfig::query("dedicated0")?;
let app = XdpApp::new("dedicated0", "192.0.2.2/24".parse()?)
    .queues([0, 1]).mode(XdpMode::Native).udp_client_rss(udp_rss);
// Inside the callback; UDP association has no handshake and sends no packet:
let mut socket = xdp_net::udp::UdpSocket::connect(
    &worker.reactor, remote, xdp_net::udp::UdpOptions::default(),
)?;
socket.send(&request).await?;
let length = socket.recv(&mut response).await?;
```

`tcp::RssConfig` and `udp::RssConfig` are different concrete types behind the
shared [RSS implementation](../crates/xdp-net/src/rss.rs). Their Linux queries
use the corresponding IPv4 transport flow type, and rechecks require exactly
that protocol's four-tuple fields. A TCP policy cannot enable UDP clients, nor
can a UDP policy enable TCP active opens. Keys, RETA lookup, shape validation,
namespace/interface binding, and unchanged-setting checks are otherwise shared.

The runner similarly shares distinct typed TCP and UDP port registries using
the [same allocation/lease mechanism](../crates/xdp-net/src/ports.rs).
UDP services can share a fixed port across queue IDs; connected/ephemeral
reservations are exclusive across the group and exclude service ports.
TCP and UDP may use the same numeric port. UDP close/drop removes the socket
and reservation immediately, without TCP's close/reset/TIME_WAIT holds.
Low-level groups pass both registries to `Reactor::new_with_port_registries`
and configure `with_udp_rss` before creating sockets.

UDP `connect` selects the source address for its fixed peer and atomically
reserves an eligible port before any datagram can be queued. It does not create
an ICMP/error delivery channel or guarantee peer reachability. Sends to another
peer are rejected, and receives filter exact peer IP/port before truncation.
Foreign packets are discarded in bounded batches; a receive yields and wakes
itself only when additional queued packets need filtering. Application receive
deadlines remain necessary. This is peer association, not authentication.

Ordinary multi-queue `bind`, including fixed-port clients, stays guarded even
with UDP RSS configured. Fixed-port servers retain the explicit documented
`bind_server` reply-ownership contract. Arbitrary peer changes would invalidate
the chosen reverse tuple, so they are not supported by connected sockets.

The [UDP acceptance cases](../crates/xdp-net-test/tests/networking/udp.rs) verify
one single-queue client without RSS and eight simultaneous RSS-selected clients,
four per worker, for both on-link and routed peers. Every client exchanges more
than 1 MiB of exact empty/odd/max-size datagrams with Linux. One independent
bit-by-bit reference is shared with TCP tests, while UDP uses its own fixture
key/table and protocol-17 reply rules. Exact filter counts and Linux endpoints
match each assigned worker; adjacent candidate ports alternate eligibility to
bound shared-cursor scanning. The routed UDP fixture explicitly proves that
hashing the gateway rather than the remote peer would select different queues.
Service-port exclusion, unrelated TCP port occupancy, ARP sharing, timer
progress, and complete runner teardown are retained.

Unit cases verify peer filtering (IP and port) before truncation, continuation
after the bounded filter budget, cancellation and empty datagrams, source
selection, shared reservation exclusivity and immediate release, missing/wrong
protocol policies, ineligible-port and invalid-input rollback. A compile-fail
documentation test verifies policy type separation. UDP-specific querying also
rejects unreported veth settings without attaching XDP. This is deterministic
virtual placement, not physical-NIC UDP RSS acceptance.

## Verification and remaining gates

The [application cases](../crates/xdp-net-test/tests/networking/app.rs) verify:

- Eight simultaneous outbound connections, four per worker, each exchanging
  exactly 1 MiB with Linux through 4 KiB userspace TCP buffers.
- An independent bit-by-bit reference hash determines fixed TC reply rules,
  installed/read back before SYNs. The policy uses a non-round-robin table.
  The fixture key makes adjacent candidate ports alternate queues, bounding
  shared-cursor scanning within the installed rules for any worker interleaving.
- Distinct source ports, correct tuple/worker ownership, and actual rule counters
  showing traffic on both queues.
- Pending connects cancelled on each worker before SYN submission, followed by
  successful connections and final socket/frame/TX reclamation.
- A read-only RSS query rejects unreported veth settings without attaching XDP.
- An isolated forwarding router verifies off-subnet active opens on both workers:
  exact 1 MiB exchanges, gateway ARP and Ethernet destination, original remote IP
  endpoints, independently derived reply rules, and complete runner cleanup.
- On-link and gateway neighbors expire and re-resolve independently on each
  worker while the same TCP connections stay open. Initial/cached transfers
  precede a 61-second stack-time advance; a fresh wire ARP request and another
  exact 1 MiB exchange are required. Fan-out is drained before the next worker
  advances so the first reply cannot mask the second expiry.

Unit tests cover
[published Toeplitz hash vectors](https://learn.microsoft.com/en-us/windows-hardware/drivers/network/verifying-the-rss-hash-calculation),
eligibility/occupancy, nonconsecutive queue IDs, malformed configurations,
no eligible port, unsupported hash/transform settings, and cancellation with
reservation retention until cleanup. Regression tests cover destination-aware
source selection with/without RSS and rejection of mismatched namespace/interface
identities. Port tests cover exhaustion and hold-down expiry without long sleeps.

A read-only query check on 2026-12-05 succeeded on this machine's `eth0`;
`ens1` did not expose the required IPv4 TCP RSS fields and was explicitly
rejected. No XDP attachment, RSS modification, or test traffic was applied to
either management interface. This establishes query behavior, not hardware
reply-placement correctness.

A separate isolated namespace check confirmed that retained queries still read
the original interface after a namespace switch, even when a dummy interface
has the same name and index in the new namespace. That other namespace's
identity was rejected, and renaming its dummy interface did not affect the
retained query. Only the isolated dummy interface was modified.

Still required: physical-NIC RSS acceptance with an approved dedicated interface
and independent peer, active-open failure under traffic, and readiness/map
publication ownership in [MultiQueue.md](MultiQueue.md). Fatal ARP endpoint
disconnection now passes with established TCP/UDP flows and pending receive I/O.
Virtual steering does not establish RSS behavior or performance scaling.

## F-Stack prior art

Source review on 2026-12-05 of
[F-Stack](https://github.com/F-Stack/f-stack/tree/52514377b89750ffc03a93f401c22d2d4f269d5f),
`dev` revision `52514377b89750ffc03a93f401c22d2d4f269d5f`, found an implemented
solution for automatically allocated client ports on supported, configured RSS
hardware. This is source evidence, not a live hardware validation performed here.

F-Stack coordinates port selection with the receive queue:

1. Its DPDK setup programs the RSS key and
   [indirection table](https://github.com/F-Stack/f-stack/blob/52514377b89750ffc03a93f401c22d2d4f269d5f/lib/ff_dpdk_if.c#L1089).
   Table entry `i` selects queue `i % queue_count`.
2. [ff_rss_check](https://github.com/F-Stack/f-stack/blob/52514377b89750ffc03a93f401c22d2d4f269d5f/lib/ff_dpdk_if.c#L4530)
   computes a Toeplitz hash of the inbound tuple. It accepts only ports whose
   reply maps to the current worker. Its masked-hash/modulo calculation follows
   the table it programs; it is not an arbitrary `hash % worker_count` approximation.
3. FreeBSD's
   [port-allocation path](https://github.com/F-Stack/f-stack/blob/52514377b89750ffc03a93f401c22d2d4f269d5f/freebsd/netinet/in_pcb.c#L1030)
   combines queue-compatible selection with local PCB occupancy checks before
   connecting. Optimizations include precomputed candidate-port tables and
   [Toeplitz reverse calculation](https://github.com/F-Stack/f-stack/blob/52514377b89750ffc03a93f401c22d2d4f269d5f/lib/ff_dpdk_if.c#L4843);
   unavailable fast paths fall back to candidate scanning.

With a stable, correctly matched RSS configuration, the same reverse tuple
belongs to only one queue. Thus RSS-aware allocation can prevent duplicate
outbound tuples across workers without a shared exclusive-local-port allocator.
Different remote tuples may reuse a local port. This does not establish our
stronger group-wide listener exclusions or exclusive-local-port policy.
Caller-bound nonzero ports bypass F-Stack's automatic RSS-selection path, so
automatic allocation is not evidence that arbitrary explicit ports are safe.

Our AF_XDP implementation retains the shared registry and uses the Linux NIC's
reported parameters rather than assuming F-Stack's programmed layout.
Explicit caller-selected source ports, if added to our API, would need the same
placement check. Hardware settings and actual reply placement must agree;
copying F-Stack's modulo calculation alone would not establish that.

## References

- [Linux RSS and indirection tables](https://docs.kernel.org/networking/scaling.html#rss-receive-side-scaling)
- [Linux AF_XDP and XSKMAP](https://docs.kernel.org/networking/af_xdp.html#xskmap-bpf-map-type-xskmap)
- [tc skbedit queue mapping](https://man7.org/linux/man-pages/man8/tc-skbedit.8.html)
- [Worker and multi-queue design](MultiQueue.md)
- [Single-producer ARP design](ARP.md)
