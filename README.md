# rust-xdp-net

A Cargo workspace containing `xdp-net`, a bounded Linux AF_XDP packet I/O
library, `xdp-smoke`, its packet verification harness, and `tcp-smoke`, a
synchronous smoltcp TCP/IP interoperability diagnostic. They use
[xsk-rs](https://github.com/DouglasGray/xsk-rs) and libxdp's default XDP redirect
program. Async sockets and framework integration are not implemented yet.

See the [networking design](docs/Design.md) for the architecture and verification
milestones toward userspace TCP and async framework support.

## Prerequisites

- A Rust toolchain supporting edition 2024, including rustfmt and Clippy.
- Linux with BPF, AF_XDP, veth, and network namespace support.
- `sudo`, `ip`/`tc` (iproute2), and `timeout` (coreutils).
- Python 3.12+ (standard library only); TCP interoperability tests also need `ethtool`.
- Native build dependencies. On Ubuntu/Debian:

  ```sh
  sudo -A apt-get install build-essential pkg-config clang libclang-dev libelf-dev zlib1g-dev
  ```

The crate builds vendored libxdp/libbpf; system libxdp is not required.

## Run the smoke test

```sh
python3 scripts/test_xdp.py
```

Run as your normal user, **not** `sudo ...`. The launcher builds with one
Cargo job, then uses `sudo -A` to run privileged `unittest` cases using the same
Python interpreter. Cargo never runs as root.

Per-test resource contexts create a fresh, uniquely named network namespace and veth pair
for each case, with fixed test MAC addresses and IPv6 address generation
disabled. The two named cases cover the single-frame smoke test and
`--stress`. The Rust binary:

1. Allocates one UMEM per endpoint with disjoint 32-frame RX and TX pools.
2. Uses generic/SKB XDP and explicitly requests AF_XDP copy mode.
3. Preserves the single-frame test, verifying an exact 60-byte Ethernet frame.
4. In stress mode, fills both TX pools, checks backpressure with 16-entry
   rings, and pauses receiver consumption while retaining all 32 RX frames.
5. After recovery, exchanges 10,000 frames per direction, with 2,500 each of
   60, 128, 512, and 1514 bytes. It verifies run/phase/direction identifiers,
   sequence uniqueness, and every payload byte, accepting out-of-order arrival.
6. Checks final frame ownership, TX completion accounting, and kernel drop and
   invalid-descriptor counters. Prints `PASS`, or `FAIL` with a nonzero exit.

The smoke and pressure phases have five-second deadlines; sustained duplex
traffic has a ten-second deadline. The script additionally imposes process
timeouts of 15 seconds for smoke and 30 seconds for stress, each with a
two-second kill grace period. It removes its namespace, interfaces, and
attached programs on exit, including ordinary interruption. An uncatchable
kill or host crash can require manual cleanup of the namespace printed by
`ip netns list`.

The Python entry point runs privileged unittest cases through `sudo -A`
with an additional 60-second overall deadline and five-second kill grace.

The loss-free stress test paces traffic with an eight-frame outstanding
window. The pressure phase intentionally retains buffers but does not send
beyond RX capacity; it is not an intentional packet-loss/overload test.

This tests actual AF_XDP transmission, XDP redirection, and reception through
veth. It does **not** establish physical-NIC native XDP or zero-copy support,
and does not touch the host's active interfaces or routes.

If bpffs is not mounted, libxdp may report that it is loading a single program
without its dispatcher. This is sufficient for these isolated interfaces; the
test does not mount bpffs or need to share an interface with other XDP programs.
libbpf may also log that it is skipping libxdp metadata sections.

The binary takes `[--stress] <tx-interface> <rx-interface>` arguments. Use the
script: running it directly on active interfaces can redirect their ingress
traffic. Its Ethernet frames use the MAC addresses configured by the script.

## Packet I/O API

`xdp-net::PacketSocket` owns queue-zero resources and keeps raw descriptors
private. `try_send()` copies into a free TX frame and returns `false` on
backpressure; `progress()` performs bounded, nonblocking queue maintenance.
`receive()` returns a borrowed `ReceivedFrame` that recycles its RX frame on
drop. Buffers are not reallocated or reused while kernel-owned, and a queue
maintenance error stops the socket rather than retrying ambiguous ownership.
The API is currently limited to the small, fixed pools used by the tests.

`transmit()` reserves a writable TX token and a pending-queue slot; dropping
an unused token returns the frame, including during unwinding. `XdpDevice`
implements smoltcp's Ethernet `Device` with paired RX/TX tokens, a 1514-byte
Ethernet frame limit (1500-byte IP MTU), and software checksums. If no reply
buffer is available, a paired receive leaves the incoming packet queued.
Call `XdpDevice::progress()` before and after bounded smoltcp polling to drive
completions/refills and surface I/O errors.

## Run TCP interoperability tests

```sh
python3 scripts/test_tcp.py
```

Like the raw test, run as your normal user. The launcher builds with one Cargo
job, then elevates only the unittest runner. Each test gets separate Linux-client and
userspace-server namespaces:

```text
Linux TCP/IP, 192.0.2.1/24 <-- veth --> XdpDevice + smoltcp, 192.0.2.2/24
```

The server IP is never assigned to the kernel. The harness disables and reads
back checksum/segmentation/coalescing offloads only on its own veth endpoints;
physical interfaces and host-wide settings are untouched.

Resource contexts enter the client namespace for standard-library socket
operations, then restore the original namespace during cleanup. Echo tests start their
own managed Rust server and send `stop` on its stdin at teardown. The server
waits for accepted connections to close and verifies final packet ownership.
There is no suite-wide connection count or dependency on test order.

Verified cases:

- Dynamic ARP resolution and exact ICMP echo.
- 100 sequential connections with short writes and eight concurrent clients.
- Exact 1 MiB echo through 4 KiB smoltcp socket buffers.
- A paused reader that demonstrably advertises a zero TCP window, followed by
  complete recovery.
- Graceful EOF, an injected reset, and subsequent reconnect.
- Observable 40 ms client-egress delay with qdisc traffic counters.
- Dropped client ACKs with nonzero qdisc drop counters and captured smoltcp
  payload retransmission, followed by exact-once delivery and recovery.
- Userspace active open to a Linux echo server with another exact 1 MiB transfer.
- A two-second smoltcp connection timeout while TCP replies are blackholed
  but ARP remains enabled.

An independent AF_PACKET capture verifies Ethernet size limits and IPv4/TCP
checksums. Capture errors or dropped capture packets fail the test rather than
silently weakening the evidence. Each Rust process verifies final frame
accounting and TX reclamation and reports kernel drop/descriptor statistics.

Network operations have subprocess deadlines, and the complete harness has a
120-second process limit with a ten-second kill grace period. Known child
processes, impairment qdiscs, and namespaces are cleaned up on ordinary exit,
errors, and interruption. Uncatchable termination can require manual cleanup
of `xdp-tcp-client-*` / `xdp-tcp-server-*` namespaces shown by `ip netns list`.

The diagnostic's addresses, MAC, ports, buffers, and listener count are fixed
test settings, not a general server API. Its synchronous loop processes
bounded ingress batches and advances timers even without TCP ingress. Async
listeners/streams and Tokio integration are the next milestone.

## Selecting and inspecting tests

The tests use Python's built-in `unittest`; no pip packages or virtual
environment are required. The launchers support standard unittest options
plus a read-only `--list` mode:

```sh
python3 scripts/test_tcp.py -v
python3 scripts/test_tcp.py -k reset -k retransmission -q
python3 scripts/test_xdp.py -k duplex_stress -q
python3 scripts/test_tcp.py --list
```

Listing and help do not build Rust or require sudo. Ten TCP test methods
(including payload-size `subTest` cases) and two raw-packet methods live in
`tests/integration/`. Use `-k` for substring/glob filtering, repeated `-k`
options for alternatives, and `-f` to stop on the first failure. A selection
matching no tests fails rather than reporting a misleading success.

Tests run serially. Shared `TestCase` setup and `ExitStack` resource contexts
own namespaces, processes, captures, and cleanup, including interruption.
Failures are reported per test/subtest with captured diagnostics. Privileged
Python bytecode writes are disabled to avoid root-owned cache files in the
worktree. Rust ownership tests remain under `cargo test`.

## Development checks

```sh
cargo fmt --all -- --check
cargo test --workspace --locked --jobs 1
cargo clippy --workspace --all-targets --locked --jobs 1 -- -D warnings
```
