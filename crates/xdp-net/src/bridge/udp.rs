use std::{
    future::{Future, poll_fn},
    io,
    net::SocketAddrV4,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::Poll,
};

use tokio::sync::{Mutex, mpsc, oneshot, watch};

use crate::{
    runtime::ReactorHandle,
    udp::{MAX_DATAGRAM_SIZE, UdpMetadata, UdpOptions, UdpSocket},
};

use super::{CHANNEL_CAPACITY, Failure, RelayGuard, disconnected};

struct Datagram {
    payload: Vec<u8>,
    metadata: UdpMetadata,
}

struct Send {
    payload: Vec<u8>,
    peer: SocketAddrV4,
    reply: oneshot::Sender<io::Result<usize>>,
}

/// Bridge-only receive losses, excluding native socket and AF_XDP drops.
#[derive(Clone, Copy, Debug, Default)]
pub struct BridgeUdpStats {
    /// Datagrams dropped because the relay's receive queue was full.
    pub rx_dropped: u64,
}

/// A `Send + Sync` datagram handle; use Arc to share it across application tasks.
///
/// Async sends wait for native local enqueue, not merely bridge acceptance or
/// network delivery. Each direction queues at most 16 MTU-sized packets, plus
/// one pending native send and one receive scratch packet in the relay.
/// Receive overflow drops/counts packets without blocking native TX or the
/// worker. Matching empty datagrams are valid, never EOF. A short application
/// buffer consumes the packet and returns InvalidData.
///
/// Drop cancels the relay and releases the native UDP socket asynchronously.
/// Fixed-peer sockets cannot reconnect; they retain native peer filtering.
/// There is no flush, retransmission, try/poll API or merged multi-queue server.
pub struct BridgeUdpSocket {
    sends: mpsc::Sender<Send>,
    incoming: Mutex<mpsc::Receiver<Datagram>>,
    failure: watch::Receiver<Option<Failure>>,
    cancel: Option<oneshot::Sender<()>>,
    dropped: Arc<AtomicU64>,
    local: SocketAddrV4,
    peer: Option<SocketAddrV4>,
    queue: u32,
    max_send: usize,
}

impl BridgeUdpSocket {
    /// Return the native socket's bound IPv4 address and port.
    pub fn local_addr(&self) -> SocketAddrV4 {
        self.local
    }
    /// Return the queue owning the native UDP socket.
    pub fn queue_id(&self) -> u32 {
        self.queue
    }

    /// Return the fixed peer or `NotConnected` for an unconnected socket.
    pub fn peer_addr(&self) -> io::Result<SocketAddrV4> {
        self.check()?;
        self.peer.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotConnected,
                "UDP socket has no connected peer",
            )
        })
    }

    /// Snapshot receive losses in the bridge, excluding native socket and NIC drops.
    pub fn statistics(&self) -> BridgeUdpStats {
        BridgeUdpStats {
            rx_dropped: self.dropped.load(Ordering::Relaxed),
        }
    }

    fn check(&self) -> io::Result<()> {
        match &*self.failure.borrow() {
            Some(failure) => Err(failure.error()),
            None => Ok(()),
        }
    }

    /// Wait for a full datagram to be enqueued by the native socket.
    ///
    /// Cancelled sends still waiting in the relay are skipped. Cancellation
    /// racing a worker's enqueue attempt can still send the packet; cancelling
    /// its receipt cannot retract a native enqueue.
    pub async fn send_to(&self, data: &[u8], peer: SocketAddrV4) -> io::Result<usize> {
        self.check()?;
        if data.len() > self.max_send {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "UDP datagram exceeds the MTU or TX buffer capacity",
            ));
        }
        if self.peer.is_some_and(|connected| connected != peer) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "connected UDP socket cannot send to another peer",
            ));
        }
        tokio::select! {
            biased;
            failure = wait_failure(&self.failure) => Err(failure.error()),
            result = async {
                // Reserve before copying, so waiting senders do not allocate payloads.
                let permit = match self.sends.reserve().await {
                    Ok(permit) => permit,
                    Err(_) => return Err(wait_failure(&self.failure).await.error()),
                };
                let (reply, result) = oneshot::channel();
                permit.send(Send { payload: data.to_vec(), peer, reply });
                match result.await {
                    Ok(result) => result,
                    Err(_) => Err(wait_failure(&self.failure).await.error()),
                }
            } => result,
        }
    }

    /// Queue one datagram for the fixed peer and wait for the native enqueue result.
    pub async fn send(&self, data: &[u8]) -> io::Result<usize> {
        self.send_to(data, self.peer_addr()?).await
    }

    /// Receive one packet and its source address, like a Tokio UDP socket.
    pub async fn recv_from(&self, buffer: &mut [u8]) -> io::Result<(usize, SocketAddrV4)> {
        let (length, metadata) = self.recv_from_with_meta(buffer).await?;
        let smoltcp::wire::IpAddress::Ipv4(address) = metadata.endpoint.addr;
        Ok((length, SocketAddrV4::new(address, metadata.endpoint.port)))
    }

    /// Receive native source/local-destination metadata without losing boundaries.
    pub async fn recv_from_with_meta(&self, buffer: &mut [u8]) -> io::Result<(usize, UdpMetadata)> {
        self.check()?;
        let datagram = tokio::select! {
            biased;
            failure = wait_failure(&self.failure) => return Err(failure.error()),
            result = async { self.incoming.lock().await.recv().await } => result,
        };
        self.check()?;
        let Some(datagram) = datagram else {
            // A relay's channel can close before its cancellation guard publishes.
            return Err(wait_failure(&self.failure).await.error());
        };
        if datagram.payload.len() > buffer.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "UDP datagram was truncated",
            ));
        }
        buffer[..datagram.payload.len()].copy_from_slice(&datagram.payload);
        Ok((datagram.payload.len(), datagram.metadata))
    }

    /// Receive one datagram from the fixed peer. A short buffer consumes it and returns
    /// `InvalidData`.
    pub async fn recv(&self, buffer: &mut [u8]) -> io::Result<usize> {
        self.peer_addr()?;
        self.recv_from(buffer).await.map(|(length, _)| length)
    }
}

impl Drop for BridgeUdpSocket {
    fn drop(&mut self) {
        self.cancel.take();
    }
}

async fn wait_failure(receiver: &watch::Receiver<Option<Failure>>) -> Failure {
    receiver
        .clone()
        .wait_for(|failure| failure.is_some())
        .await
        .expect("UDP relay publishes cancellation before dropping status")
        .as_ref()
        .expect("failure is set")
        .clone()
}

pub(super) fn pair(
    mut socket: UdpSocket,
    queue: u32,
    peer: Option<SocketAddrV4>,
    options: UdpOptions,
    reactor: ReactorHandle,
) -> io::Result<(BridgeUdpSocket, impl Future<Output = ()>)> {
    let local = socket.local_addr()?;
    let (sends, mut commands) = mpsc::channel::<Send>(CHANNEL_CAPACITY);
    let (received, incoming) = mpsc::channel(CHANNEL_CAPACITY);
    let (status, failure) = watch::channel(None);
    let (cancel, cancelled) = oneshot::channel();
    let dropped = Arc::new(AtomicU64::new(0));
    let handle = BridgeUdpSocket {
        sends,
        incoming: Mutex::new(incoming),
        failure,
        cancel: Some(cancel),
        dropped: dropped.clone(),
        local,
        peer,
        queue,
        max_send: MAX_DATAGRAM_SIZE.min(options.tx_bytes),
    };
    let guard = RelayGuard {
        status: status.clone(),
        completed: false,
    };
    let relay = async move {
        let mut pending: Option<Send> = None;
        let mut buffer = [0; MAX_DATAGRAM_SIZE];
        let driving = poll_fn(|cx| -> Poll<io::Result<()>> {
            let mut progress = false;
            if pending.is_none() {
                match commands.poll_recv(cx) {
                    Poll::Ready(Some(command)) => {
                        pending = Some(command);
                        progress = true;
                    }
                    Poll::Ready(None) => return Poll::Ready(Err(disconnected())),
                    Poll::Pending => {}
                }
            }
            if let Some(command) = &mut pending {
                if command.reply.poll_closed(cx).is_ready() {
                    pending = None;
                    progress = true;
                } else if let Poll::Ready(result) =
                    socket.poll_send_to(cx, &command.payload, command.peer)
                {
                    let command = pending.take().expect("pending command is set");
                    let _ = command.reply.send(result);
                    progress = true;
                }
            }
            match socket.poll_recv_from(cx, &mut buffer) {
                Poll::Ready(Ok((length, metadata))) => {
                    match received.try_send(Datagram {
                        payload: buffer[..length].to_vec(),
                        metadata,
                    }) {
                        Ok(()) => {}
                        Err(mpsc::error::TrySendError::Full(_)) => {
                            dropped.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => {
                            return Poll::Ready(Err(disconnected()));
                        }
                    }
                    progress = true;
                }
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending => {}
            }
            if progress {
                cx.waker().wake_by_ref();
            }
            Poll::Pending
        });
        let error = tokio::select! {
            biased;
            error = reactor.failed() => error,
            _ = cancelled => disconnected(),
            result = driving => result.expect_err("UDP relay stops only on failure"),
        };
        status.send_replace(Some(Failure::from_error(&error)));
        drop(guard);
    };
    Ok((handle, relay))
}
