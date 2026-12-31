# rust-xdp-net

Experimental Linux networking in Rust: AF_XDP packet I/O and userspace TCP/UDP,
with worker-local HTTP/1.1, HTTP/2, axum, TLS, and gRPC adapters.

**Use a dedicated interface, never the host's uplink.** The userspace IPv4
address must not be assigned to Linux. Running requires AF_XDP/BPF privileges.
Sharing the host's NIC with Linux is [design-only](docs/SameNic.md).

On Azure MANA, [net-bench](https://github.com/youyuanwu/net-bench) measured
[417 us p99 latency](https://github.com/youyuanwu/net-bench/blob/main/docs/bench/azure-mana-f2als-v7/archive/2026-12-29/latency.md#results)
for 64-byte echoes with `xdp-adaptive`. **Provisional:** [kernel warnings](https://github.com/youyuanwu/net-bench/issues/15)
in every run prevented a reliable speedup comparison.

## Architecture

```text
+--------------------------------+--------------------------------+
| xdp-net-http                   | xdp-net-tonic                  |
| HTTP/1.1, HTTP/2, axum         | gRPC over HTTP/2               |
+--------------------------------+--------------------------------+
                |                                 |
                v                                 v
+-----------------------------------------------------------------+
| xdp-net: worker-local TCP/UDP sockets and async reactor         |
| RX polling: busy, interrupt or adaptive                         |
+-----------------------------------------------------------------+
                                 |
                                 v
+-----------------------------------------------------------------+
| smoltcp: userspace TCP/IP stack over XdpDevice                  |
+-----------------------------------------------------------------+
                                 |
                                 v
+-----------------------------------------------------------------+
| PacketSocket: AF_XDP rings and packet memory (UMEM) per queue   |
+-----------------------------------------------------------------+
                                 |
                                 v
+-----------------------------------------------------------------+
| Linux AF_XDP (copy mode), XDP receive steering and NIC driver   |
+-----------------------------------------------------------------+
```

Applications can use TCP/UDP directly or work with
[raw Ethernet frames](docs/Reference.md#library-apis) through `PacketSocket`.
The TCP/IP stack runs in userspace, but the kernel still handles AF_XDP
packet I/O.

## Libraries

Each crate guide includes server and client examples:

| Crate | Provides |
| --- | --- |
| [xdp-net](crates/xdp-net/README.md) | Async TCP/UDP, packet I/O, optional Tokio runner, cross-thread bridges |
| [xdp-net-http](crates/xdp-net-http/README.md) | HTTP clients/servers, connection pooling, axum, optional OpenSSL TLS |
| [xdp-net-tonic](crates/xdp-net-tonic/README.md) | Worker-local gRPC and optional standard tonic server/channel bridges with OpenSSL support |

The three libraries are versioned together. For local development, use
path dependencies from this checkout. The test harness and `xtask` are private.

Native sockets stay on their owning worker's thread. The Tokio runner supplies
a reactor and LocalSet per queue; bridges support external Tokio tasks.

## RX polling modes

`XdpApp::poll_mode` selects how workers handle idle queues:

- **Busy** (default): poll continuously, yielding to local tasks each round.
- **Interrupt**: wait after the first idle round.
- **Adaptive**: keep polling through short gaps, then wait after a configurable
  number of consecutive idle rounds.

Both waiting modes use Linux AF_XDP socket readiness, not direct NIC interrupt
control. See [worker configuration](docs/Reference.md#worker-polling) or use
the [core poller](docs/Reference.md#custom-executors) without Tokio.

## Quick start

Requires Linux with BPF/AF_XDP support and Rust via rustup
([pinned toolchain](rust-toolchain.toml)). On Ubuntu/Debian, install the native
build dependencies (including optional TLS support):

```sh
sudo -A apt-get install build-essential pkg-config clang libclang-dev libelf-dev zlib1g-dev libssl-dev
```

Build as your normal user. Replace `dedicated0` with your dedicated interface:

```sh
cargo build -p xdp-net --example tcp_echo_server --features tokio --locked --jobs 1
sudo -A target/debug/examples/tcp_echo_server dedicated0 --address 192.0.2.2/24 --port 8000
```

This starts a TCP echo server on queue zero in generic XDP/copy mode.
For adaptive polling, append `--poll-mode adaptive --idle-poll-threshold 64`
to the server command.
From a directly connected Linux peer configured as `192.0.2.1/24`, use netcat:

```sh
printf 'hello\n' | nc -N 192.0.2.2 8000
```

Ctrl+C stops the server. See the [usage reference](docs/Reference.md#configurable-tcp-echo-server)
for veth offload requirements, gateways, and multi-queue setup. Runnable
[HTTP/TLS](docs/Reference.md#http-application-apis) and
[gRPC](docs/Reference.md#grpc-application-apis) examples are also available.

## TCP example

A sequential echo server using `xdp-net` (`tokio` feature),
`futures-util` (`io` feature), and `anyhow`:

```rust
use futures_util::io::{AsyncReadExt, AsyncWriteExt};
use xdp_net::{XdpApp, tcp::{TcpListener, TcpOptions}};

fn main() -> anyhow::Result<()> {
    XdpApp::new("dedicated0", "192.0.2.2/24".parse().unwrap())
        .run(|worker| async move {
            let mut listener =
                TcpListener::bind(&worker.reactor, 8000, 8, TcpOptions::default())?;
            loop {
                let mut stream = listener.accept().await?;
                let mut buffer = [0; 1024];
                loop {
                    let n = stream.read(&mut buffer).await?;
                    if n == 0 {
                        break;
                    }
                    stream.write_all(&buffer[..n]).await?;
                }
                stream.close().await?;
            }
        })
}
```

See the [TCP client](crates/xdp-net/README.md#tcp-client) and the
[minimal reactor-based example](crates/xdp-net/examples/tcp_echo.rs).

## Current limits

- AF_XDP uses copy mode.
- [Queue sizing](docs/Reference.md#queue-sizing-and-statistics) defaults to 256
  descriptors per ring and separate pools of 512 RX and 512 TX frames per queue.
- Multi-queue TCP/UDP requires stable receive steering and all network ARP on
  one configured producer (queue zero by default). HTTP/gRPC acceptance currently
  covers single-queue operation.
- Veth tests do not establish physical-NIC RSS, zero-copy, or production performance.
- Drain HTTP/gRPC before returning worker callbacks; XdpApp shutdown cancels work.

## Testing

Run unprivileged tests, then build and run the isolated networking suite:

```sh
cargo test --workspace --locked --jobs 1
cargo run -p xtask --locked --jobs 1 -- archive
target/debug/xtask run
```

Networking tests require cargo-nextest and namespace/veth tools. The runner
requests sudo only for execution, not compilation, and uses disposable interfaces.
For repeated runs of an approved build without repeated password prompts, see
the optional [machine-wide snapshot](docs/Reference.md#machine-wide-test-snapshot).
See [test setup and filtering](docs/Reference.md#build-once-run-the-archive),
[coverage](docs/Reference.md#what-the-tests-verify), and
[CI](.github/workflows/ci.yml).

## Documentation

- [Usage, API details, and lifecycle contracts](docs/Reference.md)
- [Architecture](docs/Design.md)
- [Multi-queue operation](docs/MultiQueue.md), [ARP sharing](docs/ARP.md), and [RSS-aware clients](docs/RSS.md)
- [Proposed same-NIC coexistence](docs/SameNic.md)
