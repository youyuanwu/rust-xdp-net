# Same-NIC Linux and AF_XDP design

Status: proposed, not implemented. This document designs direct AF_XDP clients
and servers on a NIC that also carries ordinary Linux traffic. It is not
permission to attach XDP to a live management interface. Existing constructors
and examples remain dedicated-interface-only.

See the [overall design](Design.md), [worker ownership design](MultiQueue.md),
[RSS design](RSS.md), and [ARP design](ARP.md) for the implemented foundation.
Same-NIC acceptance does not replace their outstanding readiness, active-open
failure, or physical-NIC steering gates.

## Objective and decision

Use one Linux-owned NIC for both:

- Linux TCP/IP, SSH, management, and other OS services.
- Queue-local userspace TCP/IP and HTTP/HTTPS through `xdp-net`.

**Reserve one distinct IPv4 address for the userspace application and redirect
its traffic selectively. Pass unrelated traffic to Linux.** Retain the NIC's
Linux driver; do not unbind it to VFIO. A second physical NIC, port, or cloud
network interface is not required.

The distinction is between ownership of addresses and flows, not ownership of
the entire device. Both paths still share physical bandwidth, receive queues,
driver execution, interrupts, and possibly CPU resources. This is coexistence,
not hardware resource isolation or a guarantee of higher HTTP performance.

```text
                         one Linux-owned NIC
                                  |
                     driver/native XDP classifier
                         /                    \
                unrelated traffic          application IPv4/ARP
                     XDP_PASS               ownership/readiness gate
                        |                    /                \
                  Linux TCP/IP        ready, correct queue    unavailable
                  SSH, OS services       XDP_REDIRECT          XDP_DROP
                                              |
                                      queue-bound AF_XDP
                                              |
                                      owning worker/UMEM
                                      smoltcp -> TLS -> HTTP
```

AF_XDP TX submits application Ethernet frames through the device. It does not
use a veth, the Linux TCP/IP stack, or host routing/NAT. Native XDP and AF_XDP
copy mode remain the initial hardware target; zero-copy is a separate feature
and acceptance gate.

## Scope

The first release supports:

- One userspace IPv4 address and one attachment owner per deployment.
- Ordinary untagged Ethernet, the existing MTU/frame bounds, and explicitly
  selected native-XDP/copy-mode operation.
- TCP clients and servers, including the existing HTTP and optional TLS
  adapters, without changing their public transport boundary.
- A first single-queue proof with externally verified ingress placement,
  followed by independently gated multi-queue support.
- Linux traffic on the same queues, provided the classifier does not redirect it.

Not included:

- Sharing Linux's primary IP by splitting TCP/UDP port ranges.
- Automatic cloud provisioning, NIC/RSS reconfiguration, or host route changes.
- Arbitrary existing XDP program chaining, transparent failover, or TCP-state
  migration between workers or interfaces.
- Userspace IPv6, multicast services, VLAN/tunnel deployments, fragmented IPv4
  reassembly, or AF_XDP multi-buffer support.
- A generic firewall, router, proxy, DNS resolver, or HTTP retry mechanism.

Using XDP only for filtering while HTTP uses ordinary Linux sockets is a
different, simpler deployment; it does not exercise this userspace stack.

## Address, routing, and TX ownership

Let `OS_IP` be Linux's normal address and `APP_IP` the userspace address.
They must differ. Configure `APP_IP` only in smoltcp, not on a Linux interface,
loopback, or a local route. Preflight checks cover the entire relevant network
namespace, not just the chosen interface. The application uses the device's
existing unicast MAC; it does not invent a second MAC.

On bare metal, the network operator reserves a routable, nonconflicting address.
On Azure, provision a **secondary IPv4 IP configuration on the existing Azure
NIC resource**. An arbitrary unused-looking subnet address is insufficient:
the cloud must authorize its source and destination traffic. This does not
create a second NIC or turn the existing accelerated VF into an independent NIC.

Azure's normal multiple-IP instructions configure secondary addresses in the
guest OS. This design deliberately uses smoltcp instead; independent wire
tests must establish that cloud delivery and source validation work without
Linux owning `APP_IP`. Provisioning alone is not proof of that behavior.

The operator supplies the application CIDR and usable on-link gateway.
Reuse `XdpApp::gateway` to install the route in each userspace stack; leave
Linux's addresses, routes, DHCP, and management defaults unchanged. Dynamic
neighbor discovery and expiry remain smoltcp's responsibility. Do not copy a
kernel neighbor entry into a permanent userspace cache as a substitute for ARP.

Ensure guest configuration agents will not later assign `APP_IP` to Linux.
Monitor address/local-route, device and attachment changes during operation;
conflicting ownership fails the group and retains quarantine. Do not remove
an operator's address/route or silently transfer ownership to Linux.

For external HTTP/HTTPS, separately verify cloud outbound connectivity,
security rules, and return routing for `APP_IP`. A working OS request from
`OS_IP` does not prove outbound access from the secondary address. Public
server exposure also requires the appropriate cloud/public routing or load
balancer configuration. Host netfilter/NAT does not automatically apply to
direct AF_XDP traffic; retain upstream/cloud policy.

The shared-NIC device path must reject TX frames with an unexpected source
MAC or source IP. Supported ARP sends must use the application identity.
Return explicit errors rather than submitting invalid frames or changing
host settings to make them work. These checks prevent accidental misuse;
they are not isolation from another privileged process on the host.

Two userspace workers may share application listener ports under the existing
port registry. Kernel TCP-port reservations are unnecessary because the IP
identity differs. The registry still does not coordinate other userspace
processes: exclusive deployment/address ownership must be established first.

## Ingress classifier

### Ownership precedes readiness

Use a small bounded eBPF classifier with the following policy:

| Packet | Action |
| --- | --- |
| IPv4 destination other than `APP_IP` | `XDP_PASS` |
| IPv6 and unrelated Ethernet protocols | `XDP_PASS` |
| Valid Ethernet/IPv4 ARP targeting an OS address or another address | `XDP_PASS` |
| Supported IPv4 destination `APP_IP`, ready owner on this device/queue | Redirect to that queue's XSK |
| Valid Ethernet/IPv4 ARP targeting `APP_IP`, ready ARP owner on this device/queue | Redirect to its queue-bound XSK |
| Identifiable application packet while quarantined, queue unavailable, or on an unsupported path | Count and `XDP_DROP` |
| Identifiable application packet with unsupported framing or fragmentation | Count and `XDP_DROP` |

Match **the whole application IP**, not just HTTP ports. Client destination
ports vary, TLS does not change TCP ownership, and ICMP/control packets do not
necessarily have an outer TCP header. Application IP packets for unopened
ports also belong to smoltcp, not Linux.

The program parses headers only far enough to identify ownership and supported
framing. Validate bounds, Ethernet/ARP types and lengths, IPv4 version/IHL/
total length, and fragmentation fields before redirecting. Keep parser work
bounded; no payload processing or TCP state machine in BPF.

If a complete ownership field identifies `APP_IP` but the rest is invalid,
drop it. A truncated/unrecognizable frame must not cause a blanket drop of
possibly unrelated host traffic; pass it to Linux's normal validation instead.
This is not a guarantee for arbitrary malformed or undeclared encapsulations.
Reject VLAN/tunnel/multi-buffer deployment profiles in the first release.
Recognize standard VLAN headers within a fixed parser bound so identifiable
tagged application traffic can be quarantined rather than accidentally passed.
Driver VLAN stripping/metadata behavior must be established during preflight.

Do not globally drop fragmented host packets. Application fragments are
explicitly unsupported and dropped, including non-first fragments, using the
destination IP rather than trying to locate transport ports.

### Redirect behavior and maps

Keep the initial map model small:

- A configuration/state record: `APP_IP`, actual data-device ifindex, deployment
  generation, and whether application redirection is enabled.
- Queue readiness records keyed by actual RX queue ID.
- An XSKMAP owned by this deployment, with sockets bound to the same data
  device and actual queue IDs.
- Bounded per-CPU counters for decisions and failure reasons.

`APP_IP` ownership remains configured when redirection is disabled. Readiness
controls delivery, not whether owned packets fall through to Linux.
For owned traffic, use `bpf_redirect_map(..., XDP_DROP)` as the missing-entry
fallback. Do not reuse the default redirect program's `XDP_PASS` fallback.
No empty-map, paused-worker, startup, or shutdown transition should deliver a
well-formed owned packet to Linux while the claim is active.

Publish the global enabled state only after all required socket and readiness
records are installed. Do not assume multiple map updates form a transaction.
Workers and sockets remain alive across publication; disable delivery before
removing their records. Packets already selected for redirection can outlive a
state change, so teardown must also account for in-flight kernel/ring activity.

An XDP redirect decision is not proof of successful RX delivery. Map fallback,
device/queue mismatch, fill-ring exhaustion, and downstream redirect failures
need separate evidence from XSK and kernel counters.

## ARP and ICMP coexistence

Separate IPs let the classifier distinguish neighbor traffic even when both
stacks use the same MAC:

- Requests/probes targeting `APP_IP` and replies whose target protocol address
  is `APP_IP` belong to the application.
- Gateway replies targeting `OS_IP`, requests for `OS_IP`, and unrelated
  broadcasts continue to Linux.
- Userspace gateway requests originate from `APP_IP`; their replies must return
  to the application's ARP path.

Do not redirect all ARP because it is broadcast, and do not direct all packets
for the shared MAC into AF_XDP. Either would interfere with Linux.
The first release does not clone a frame simultaneously to Linux and an XSK.
Reject environments requiring that behavior until a bounded, separately tested
control-plane delivery design exists.

Retain normal-stack ARP validation and expiry. Establish address uniqueness
before activation and test probes/conflicting announcements; the classifier
does not itself implement address-conflict recovery or authenticate neighbors.
Do not change global ARP sysctls as an implicit workaround.

The existing multi-queue ARP implementation requires **all application network
ARP on one configured queue** and fans out bounded copies of replies. It does not make
arbitrary hardware ARP placement safe. If the deployment cannot satisfy that
contract, either:

1. Use a verified single-queue topology; or
2. Add and validate bounded cross-worker ARP handling as a distinct prerequisite.

ICMP echo and ICMP errors addressed to `APP_IP` must never go to Linux simply
because they lack the HTTP port. For multi-queue errors, the quoted original
tuple may identify a different worker from the outer packet's RSS hash.
Steering or bounded control-packet delivery must reach the owning TCP stack.
The current ARP fan-out is not a general ICMP demultiplexer. Multi-queue release
is blocked until this is resolved and tested.

Do not claim complete PMTU or ICMP-error propagation merely because packets
reach smoltcp. Validate current stack behavior explicitly. Unsupported remote
MTUs/errors must produce bounded observable request failure, not an indefinite
hang or a claim of successful delivery.

## Receive queues and flow placement

XSKMAP redirection cannot move a frame to an XSK on a different device or RX
queue. The key may be arbitrary, but the target socket's binding must match
the actual ingress device and `ctx->rx_queue_index`. A CPU-map redirect does
not automatically change that hardware queue identity.

The single-queue proof requires known placement for application TCP, ARP, and
required ICMP traffic. Binding queue zero, reducing only the application's
worker count, or transmitting on queue zero does not establish reply placement.
Do not change the host's queue count or global RSS table to satisfy this proof.
If necessary steering is unavailable, report the deployment as unsupported.

For multi-queue:

- Configure a worker/XSK for every queue application traffic can reach.
- Keep TCP state, descriptors, UMEM, and normal data processing queue-local.
- For clients, reuse RSS-aware source-port allocation so the returning tuple
  maps to the initiating worker before any SYN is sent.
- For servers, establish stable receive placement throughout each flow.
- Verify TCP hash fields, key, table, transformations, and overriding rules on
  the **actual RX data device**, not an associated logical interface.
- Maintain the ARP/control contracts above. Reconfiguration invalidates the
  deployment; stop new work and fail the group rather than migrating flows.

Reserved application-only hardware queues can improve isolation, but are not
required for selective filtering. Shared queues still process Linux packets
and can suffer scheduling/bandwidth contention. Hardware flow rules, when used,
must be scoped to application traffic and operator-approved; no global RETA
rewrite, offload change, or management-traffic steering by the library.

## Attachment owner and repository integration

Introduce one shared-NIC interface session in the core, not in the HTTP crate.
It owns the custom program/maps, attachment identity, address claim,
publication state, and queue registration. Workers retain ownership of their
existing sockets, UMEMs, devices, and reactors.

| Existing component | Required integration |
| --- | --- |
| [PacketSocket](../crates/xdp-net/src/lib.rs) | Internal socket construction without default-program loading; owned XSK registration and source-identity checks |
| [XdpDevice](../crates/xdp-net/src/device.rs) | Receive a session-owned binding while retaining token/backpressure behavior |
| [XdpApp](../crates/xdp-net/src/app.rs) | Explicit shared-NIC opt-in, session lifetime, worker/application readiness and failure coordination |
| [InterfaceQuery](../crates/xdp-net/src/interface.rs) | Reuse namespace/ifindex identity; add required read-only deployment checks |
| [RSS/ports](../crates/xdp-net/src/rss.rs) | Reuse existing allocation; no unverified query fallback |
| [HTTP transports](../crates/xdp-net-http/src/client.rs) | No same-NIC classifier, addressing, or TLS policy in HTTP |

Existing dependencies already provide
`XSK_LIBXDP_FLAGS_INHIBIT_PROG_LOAD`. Use that for session-owned sockets so
construction cannot attach/reuse libxdp's queue-wide default program.
Use existing libxdp/libbpf integration to load a small BPF object and manage
maps/attachment if its exposed APIs satisfy the required lifetime guarantees.
Audit that path before adding a new loader/framework dependency.
Keep raw descriptors private.

Preserve dedicated-interface constructors and their current behavior.
Shared mode requires explicit policy/mode selection; it is never inferred
from a default route or enabled as a fallback after a dedicated bind fails.
This document does not promise an already-existing shared-NIC builder API.

Before attachment, reject unrelated programs in any relevant mode, duplicate
owners, conflicting claims, unsupported devices/framing, unreported steering,
or unavailable queues. Do not replace an existing program or append to an
unknown dispatcher. Ownership is tied to namespace/device identity and a
generation, not only an interface name or a process-local mutex.

Cleanup must verify current attachment/map identity and remove only resources
owned by that generation. An operator replacement or recreated ifindex is an
explicit ownership error, not permission to detach the new program.

## Publication, draining, and crash recovery

```text
unattached -> quarantined -> prepared -> active -> draining -> quarantined
                                \          \          \
                                 +----------+----------+-> failed/quarantined
```

`quarantined` means the address is claimed, owned ingress is dropped, and
unrelated OS ingress is passed. `active` and `draining` retain redirection
for ready queues; draining stops new application work, not established packets.

### Startup

1. Perform read-only preflight, validate the externally provisioned address,
   acquire exclusive generation ownership, and establish a recovery plan.
2. Load configured maps/program in quarantine and attach without replacement.
   Account for driver reconfiguration even though OS packets are passed.
3. Construct sockets with automatic loading inhibited; prime fill rings,
   configure stacks/routes, and start queue-owning reactors.
4. Register XSKs and acknowledge worker readiness. Servers also acknowledge
   successful listener/service initialization; clients hold outbound work.
5. After every required owner is ready, enable delivery. Clients may now
   transmit SYNs; only now report service readiness.

Factories must not deadlock by awaiting external traffic before acknowledging
readiness. The runner needs an explicit prepare/activate handshake; its current
"all stacks prepared" barrier is not listener readiness or publication control.
Internal neighbor discovery sent during preparation must have a defined retry
path; external client application work remains gated.

On partial failure, disable delivery, roll back this generation's registrations
and sockets, and retain quarantine until the address claim is safely released.
Never report partial startup as ready.

### Graceful shutdown

1. Stop new requests/connects and service admission in userspace; retain ingress
   for established connections, FINs, ACKs, and neighbor refresh.
2. Signal HTTP graceful shutdown separately from `XdpApp` shutdown. Await server
   tasks and client uploads/response bodies; clear idle pools without aborting
   active work. Keep reactors and required ARP workers driving.
3. Complete native socket cleanup and TX reclamation within the deployment's
   explicit drain policy. On timeout, report failure and abort through the
   failure path rather than treating unfinished work as drained.
4. Disable delivery into quarantine, acknowledge stopped workers, remove XSK
   records before releasing socket resources, and join owners.
5. Release the guard/attachment only as a separate administrative action after
   external address routing/exposure and residual traffic are accounted for.

The current runner's HTTP drain and OS-thread/TX joining are not deadline-bound.
Same-NIC supervision needs explicit startup/drain/failure deadlines and a
recovery path for stalled threads/driver TX. A timeout cannot safely free a
live worker's UMEM. Report the failure and retain the guard while supervision
escalates; do not force-detach shared host resources as a shortcut.

### Failure and process exit

Worker failure disables the service group, wakes affected application I/O with
explicit errors, and leaves owned traffic quarantined. Do not route it to a
surviving queue with a different TCP stack or fall back to Linux sockets.

An ordinary RAII destructor cannot guarantee crash recovery. Before a live
deployment, provide a supervised or appropriately pinned guard whose program
and claim survive application process death. Closed sockets lose their XSKMAP
entries; the missing-entry drop policy protects the application IP while OS
traffic continues. Test the actual library/kernel pin and attachment lifetime,
including abrupt process exit; do not assume pinning an arbitrary FD is enough.

Recovery checks the guard's identity, generation, address and interface before
adopting it. Keep quarantine while replacing sockets/stacks and reactivating.
The initial release does not preserve old TCP state across restart.
Outstanding tuples/old packets and the existing TCP port hold-down must be
accounted for; its ten-second hold is not a complete 2-MSL guarantee.

The guard may remain intentionally attached after the application stops. This
is different from dedicated-interface tests' "last socket detaches" contract.
Removing it releases isolation: without any program, incoming packets again
follow ordinary Linux behavior. No fail-closed claim is made after explicit
claim release, device disappearance, or administrative guard removal.

## Azure NetVSC/MANA deployment gate

The read-only investigation on 2026-12-06 observed:

| Item | Observation, not a deployment guarantee |
| --- | --- |
| `eth0` | Linux default-route interface, `hv_netvsc` |
| `ens1` | Active MANA VF enslaved to `eth0`, no independent Linux IPv4 address |
| Native XDP features | Both advertised basic, redirect, and XDP transmit |
| AF_XDP zero-copy | Neither advertised support |
| XDP attachment | None observed on either interface |
| VF RSS | Two queues; TCP hash-field query returned unsupported |
| Logical/VF RSS | Different reported keys/tables; not interchangeable |

These are historical observations and must be rechecked. They do not prove a
socket bind, correct reply placement, a configured application IP, or external
connectivity. Lack of `ethtool` TCP field reporting must remain an error;
externally verified parameters require independent physical receive evidence.

`eth0` and `ens1` are two paths for **one cloud NIC**, not management/data NICs.
NetVSC may propagate an XDP program attached to the logical device into the VF.
Upstream MANA code also recreates RX resources when loading/unloading native
XDP. Even a pass-only program can cause transient disruption during attachment.
Current upstream source is evidence of a risk, not verification of the exact
installed driver's behavior.

Do not assume the ifindex used to attach is the one executing the program.
The Azure integration must establish actual ingress identities, propagation,
bind/TX behavior, and ownership-aware detach on both paths:

- Only the verified VF data-device/queue may redirect to its corresponding XSK.
- A logical/synthetic fallback path without the matching userspace stack must
  pass OS traffic but quarantine owned traffic, not redirect into VF-bound XSKs.
- VF disappearance, replacement, or datapath change fails the deployment.
  A userspace stack must not continue transmitting on a silently changed path.
- The logical-device guard and propagated VF program require a coordinated
  owner. Independently attaching arbitrary programs to both is not a design.
- Validate the actual driver/loader propagation and identity semantics before
  selecting the concrete attach mechanism. If both paths cannot be guarded
  safely, same-NIC operation on this configuration remains unsupported.

Live attachment, scoped hardware rules, cloud IP configuration, and recovery
are separately approved operations. Require out-of-band access and an agreed
maintenance window before modifying the uplink. Do not toggle Accelerated
Networking, detach the VF, change global offloads/queues, or disturb unrelated
workloads merely to make an HTTP request pass.

## Validation and acceptance

### Isolated coexistence proof

Use disposable namespaces/veths. On the same test-facing interface, configure
`OS_IP` in Linux and `APP_IP` only in the userspace stack. Reuse existing
captures, Linux peers, typed readiness/failure controls, and frame accounting.
All steering/offload/impairment changes remain inside the fixture.

| Gate | Required evidence |
| --- | --- |
| Classification | BPF program tests cover OS/app IPv4, ARP targets, ICMP, fragments, header truncation/options, identifiable tags, quarantine and missing slots |
| Linux coexistence | Exact OS TCP exchanges and OS ARP/ICMP continue while application traffic runs on the same interface and RX queue |
| Address separation | Application IP absent from Linux/local routes; no application TCP accepted by Linux, OS payload delivered to an XSK, or duplicate ARP ownership |
| Application client/server | Exact HTTP requests/responses both ways; persistent pools, verified HTTPS/SNI/ALPN, cancellation and readable half-close retain current behavior |
| Publication | Inject ingress before readiness, at activation, and during partial startup; owned traffic never reaches Linux under an active claim |
| Pressure | Exhaust application rings/pause consumption; application drops are counted, no Linux fallback occurs, and independent OS traffic still progresses |
| Control traffic | Gateway discovery/expiry, ICMP echo/errors, required MTU behavior, and wrong-queue rejection/delivery are demonstrated |
| Lifecycle | Graceful bodies/uploads drain; error/panic/forced process exit preserves the guard and OS traffic; recovery checks identity before adoption |
| Ownership conflict | Existing attachments, competing claims, interface recreation and operator replacement fail without removing unrelated resources |
| Final accounting | Native sockets and queued TX reclaimed, RX/TX ownership conserved, invalid descriptors absent; guard lifetime matches the declared claim |

Use finite deadlines and acknowledged injections rather than sleeps. Reuse
the existing five-second startup and three-second injected-failure test bounds
where applicable; any different fixture bound needs an explicit rationale.
Test production deadline handling separately from the current unbounded runner.
Program-unit tests alone cannot establish Linux coexistence or physical RSS.

AF_PACKET capture on the destination is not proof of what XDP redirected:
redirected packets may never reach the kernel capture hook. Use independent
peer wire capture, XDP action counters, and queue-bound XSK reports together.
Do not infer queue ownership from a successful TCP response alone.

### Physical-NIC and external-server proof

Only after isolated gates pass, and with explicit live-operation approval:

1. Recheck driver capabilities, identities, claims, propagation and recovery.
2. Verify actual data-device queues and receive placement with independent
   probes; test both queues intentionally rather than trying random ports
   until one succeeds. Establish ARP/ICMP placement as well as TCP placement.
3. Keep ordinary OS traffic running before/during/after the application.
   Record any attachment disruption; do not claim zero interruption.
4. Test a controlled external HTTP/HTTPS server using the authorized `APP_IP`,
   userspace gateway and verified TLS identity. Validate exact bytes and
   return tuples independently. The current native HTTP helpers require a
   literal IPv4 target; TLS SNI can be supplied separately.
5. Exercise approved fallback/failure tests only when the recovery plan permits
   them. Lack of such evidence blocks claims of safe NetVSC/VF lifecycle support.

### Performance proof

Compare direct same-NIC AF_XDP against Linux TCP/HTTP on the same hardware,
with matched cores, connection counts, payloads, TLS/protocol, and client load.
Report requests/second, throughput, p50/p99 latency, CPU including idle use,
memory, drops/retransmissions, and management-traffic interference.

Keep native copy mode distinct from any future verified zero-copy mode.
Pin queue workers and use NUMA-local memory where appropriate. Polling versus
wakeups is a measured tradeoff, not a prerequisite to OS coexistence.
The 32-frame pools and 16-entry rings in the pressure fixture are correctness
bounds, not production-scale tuning. See [queue sizing](Reference.md#queue-sizing-and-statistics)
for the application defaults.
Veth/NAT tests establish correctness, not physical-NIC performance.

## Implementation sequence

1. Add classifier/map decision tests and an explicit attachment-owner spike in
   isolated namespaces. Verify inhibited automatic loading, quarantine,
   namespace identity, conflicting-owner rejection, and crash lifetime.
2. Integrate explicit shared mode into socket/device/runner preparation and
   activation. Pass single-queue Linux coexistence, ARP/control, HTTP/TLS,
   pressure, drain, failure, and restart gates; retain dedicated-mode regressions.
3. Complete multi-queue readiness and active-open failure gates. Establish
   data-device RSS and ARP/ICMP delivery without cross-queue XSK redirection.
4. Audit installed NetVSC/MANA and loader propagation; produce a read-only
   deployment plan and recovery procedure before requesting live approval.
5. Provision the authorized application IP and perform the approved physical
   NIC/external-server acceptance. Leave unsupported hardware paths explicit.
6. Benchmark coexistence and copy-mode scaling. Add zero-copy only as a separate
   implementation with requested/effective-mode verification.

No phase authorizes modifying the management NIC as a side effect of tests.
No transparent downgrade, address guess, Linux fallback, or cross-worker TCP
migration is an acceptable way around a failed gate.

## References

- [Linux AF_XDP documentation](https://docs.kernel.org/networking/af_xdp.html):
  device/queue matching, XSKMAP, copy/zero-copy and need-wakeup behavior.
- [Azure NIC IP configurations](https://learn.microsoft.com/en-us/azure/virtual-network/ip-services/virtual-network-network-interface-addresses):
  multiple IP configurations on one cloud NIC; normal guest-OS setup differs
  from this userspace ownership proposal.
- [Azure MANA Linux topology](https://learn.microsoft.com/en-us/azure/virtual-network/accelerated-networking-mana-linux):
  logical NetVSC interface and its associated accelerated VF.
- [Upstream MANA XDP handling](https://github.com/torvalds/linux/blob/master/drivers/net/ethernet/microsoft/mana/mana_bpf.c)
  and [NetVSC XDP handling](https://github.com/torvalds/linux/blob/master/drivers/net/hyperv/netvsc_bpf.c):
  attachment reconfiguration and VF propagation; verify installed code separately.
