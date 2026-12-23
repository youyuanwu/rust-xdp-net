# xdp-net

Queue-local AF_XDP copy-mode networking with bounded frame ownership.
Enable `tokio` for `XdpApp`, which runs a reactor and Tokio LocalSet per queue.
Workers busy-poll by default. Use `.poll_mode(xdp_net::PollMode::Interrupt)`
to sleep when idle, or [adaptive polling](../../docs/Reference.md#worker-polling)
to spin briefly before waiting.
TCP streams use the `futures-io` traits and stay on their owning worker.
Without the `tokio` feature, [NetworkPoller](src/runtime/polling.rs) supports
all three modes with a caller-provided [Runtime](src/runtime/notifier.rs).
See [custom executors](../../docs/Reference.md#custom-executors).

Use a **dedicated interface**, never the host's uplink. The userspace IPv4 address
must not be assigned to Linux. Running requires AF_XDP/BPF privileges.

The snippets below are bodies of `fn main() -> anyhow::Result<()>`.

## TCP server

A sequential echo server on queue zero:

```rust
use futures_util::io::{AsyncReadExt, AsyncWriteExt};
use xdp_net::{XdpApp, tcp::{TcpListener, TcpOptions}};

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
```

## TCP client

Run on a separate dedicated interface/host with its own userspace address:

```rust
use futures_util::io::{AsyncReadExt, AsyncWriteExt};
use xdp_net::{XdpApp, tcp::{TcpOptions, TcpStream}};

XdpApp::new("dedicated0", "192.0.2.3/24".parse().unwrap())
    .run(|worker| async move {
        let mut stream = TcpStream::connect(
            &worker.reactor, "192.0.2.2:8000".parse()?, TcpOptions::default(),
        ).await?;
        stream.write_all(b"hello").await?;
        let mut reply = [0; 5];
        stream.read_exact(&mut reply).await?;
        assert_eq!(&reply, b"hello");
        stream.close().await?;
        drop(stream);
        while worker.reactor.socket_count() != 0 {
            tokio::task::yield_now().await;
        }
        Ok(())
    })
```
