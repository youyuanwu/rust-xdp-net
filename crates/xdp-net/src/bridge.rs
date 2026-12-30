//! Bounded TCP/UDP relays from worker-local sockets to other Tokio/OS threads.
//!
//! Run [`XdpBridge::run`] as each configured worker's application callback.
//! Streams are `Send` and implement futures-I/O; use `.compat()` for Tokio I/O.
//! Native sockets, port allocation, RSS selection and packet ownership stay on
//! their original worker. This is a copying compatibility layer, not migration.

use std::{
    future::Future,
    io,
    net::SocketAddrV4,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
};

use futures_io::{AsyncRead, AsyncWrite};
use futures_util::io::{AsyncReadExt, AsyncWriteExt};
use tokio::{
    io::{AsyncRead as TokioRead, AsyncWrite as TokioWrite, DuplexStream, ReadBuf},
    sync::{mpsc, oneshot, watch},
    task::JoinSet,
};

use crate::{
    WorkerContext,
    tcp::{TcpListener, TcpOptions, TcpStream},
};

mod udp;
pub use udp::{BridgeUdpSocket, BridgeUdpStats};

const CHANNEL_CAPACITY: usize = 16;
const BUFFER_SIZE: usize = 16 * 1024;
const CHUNK_SIZE: usize = 4096;

#[derive(Clone, Debug)]
struct Failure {
    kind: io::ErrorKind,
    message: String,
}

impl Failure {
    fn from_error(error: &io::Error) -> Self {
        Self {
            kind: error.kind(),
            message: error.to_string(),
        }
    }

    fn error(&self) -> io::Error {
        io::Error::new(self.kind, self.message.clone())
    }
}

fn disconnected() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "XDP bridge worker stopped")
}

#[derive(Clone)]
struct Worker {
    queue: u32,
    commands: mpsc::Sender<Command>,
}

#[derive(Default)]
struct Registry {
    workers: Vec<Worker>,
    failure: Option<Failure>,
}

struct Shared {
    queues: Vec<u32>,
    registry: watch::Sender<Registry>,
    next: AtomicUsize,
}

/// A cloneable `Send + Sync` TCP/UDP control handle for a fixed worker set.
///
/// Configure the same queue IDs as XdpApp. Commands wait for all workers to
/// register, and failure of any registered worker permanently closes the bridge.
/// A multi-queue listener binds on every worker, not a round-robin subset.
#[derive(Clone)]
pub struct XdpBridge {
    shared: Arc<Shared>,
}

/// Compatibility name for the original TCP bridge control handle.
pub type TcpBridge = XdpBridge;

impl XdpBridge {
    /// Configure the expected worker queues. IDs must be unique and multi-queue sets must include
    /// zero.
    pub fn new(queues: impl IntoIterator<Item = u32>) -> io::Result<Self> {
        let queues: Vec<_> = queues.into_iter().collect();
        if queues.is_empty()
            || (queues.len() > 1 && !queues.contains(&0))
            || queues
                .iter()
                .enumerate()
                .any(|(index, queue)| queues[..index].contains(queue))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "bridge queues must be nonempty, unique, and include zero for multiple workers",
            ));
        }
        Ok(Self {
            shared: Arc::new(Shared {
                queues,
                registry: watch::channel(Registry::default()).0,
                next: AtomicUsize::new(0),
            }),
        })
    }

    /// Wait for every configured worker to register or for a bridge failure.
    pub async fn wait_ready(&self) -> io::Result<()> {
        let mut registry = self.shared.registry.subscribe();
        let ready = registry
            .wait_for(|state| {
                state.failure.is_some() || state.workers.len() == self.shared.queues.len()
            })
            .await
            .expect("bridge retains its registry sender");
        match &ready.failure {
            Some(failure) => Err(failure.error()),
            None => Ok(()),
        }
    }

    async fn workers(&self) -> io::Result<Vec<Worker>> {
        self.wait_ready().await?;
        let registry = self.shared.registry.borrow();
        if let Some(failure) = &registry.failure {
            return Err(failure.error());
        }
        Ok(registry.workers.clone())
    }

    async fn select_worker(&self) -> io::Result<Worker> {
        let mut workers = self.workers().await?;
        let index = self.shared.next.fetch_add(1, Ordering::Relaxed) % workers.len();
        Ok(workers.swap_remove(index))
    }

    /// Dial on a selected worker using native TCP options and RSS port selection.
    ///
    /// Cancellation aborts an in-progress handshake. Multi-queue connects still
    /// require XdpApp's TCP RSS policy; the bridge installs no steering rules.
    pub async fn connect(
        &self,
        remote: SocketAddrV4,
        options: TcpOptions,
    ) -> io::Result<BridgeTcpStream> {
        let worker = self.select_worker().await?;
        let (reply, result) = oneshot::channel();
        worker
            .commands
            .send(Command::Connect {
                remote,
                options,
                reply,
            })
            .await
            .map_err(|_| disconnected())?;
        result.await.map_err(|_| disconnected())?
    }

    /// Bind UDP on a selected worker, using the native bind policy.
    ///
    /// Ordinary binds require a single-queue stack; configuring UDP RSS does
    /// not enable arbitrary-peer multi-queue binds. No server steering is added.
    pub async fn bind_udp(
        &self,
        port: u16,
        options: crate::udp::UdpOptions,
    ) -> io::Result<BridgeUdpSocket> {
        self.udp_socket(port, None, options).await
    }

    /// Allocate an ephemeral UDP socket associated with one fixed peer.
    ///
    /// Multi-queue clients require XdpApp's separate UDP RSS policy. Peer
    /// filtering and source-port selection remain in the native socket.
    pub async fn connect_udp(
        &self,
        peer: SocketAddrV4,
        options: crate::udp::UdpOptions,
    ) -> io::Result<BridgeUdpSocket> {
        self.udp_socket(0, Some(peer), options).await
    }

    async fn udp_socket(
        &self,
        port: u16,
        peer: Option<SocketAddrV4>,
        options: crate::udp::UdpOptions,
    ) -> io::Result<BridgeUdpSocket> {
        let worker = self.select_worker().await?;
        let (reply, result) = oneshot::channel();
        worker
            .commands
            .send(Command::Udp {
                port,
                peer,
                options,
                reply,
            })
            .await
            .map_err(|_| disconnected())?;
        result.await.map_err(|_| disconnected())?
    }

    /// Bind one service on every configured worker with a shared accept queue.
    ///
    /// Cancellation or failure rolls back earlier binds. Dropping the returned
    /// listener stops acceptance; already accepted streams remain independent.
    /// Native accept errors, including socket exhaustion, are terminal for this
    /// listener on all workers. Endpoint loss during handoff affects only that
    /// connection and is returned by accept without stopping the worker.
    pub async fn listen(
        &self,
        port: u16,
        backlog: usize,
        options: TcpOptions,
    ) -> io::Result<BridgeTcpListener> {
        let workers = self.workers().await?;
        let (accepted, incoming) = mpsc::channel(CHANNEL_CAPACITY);
        let listener = BridgeTcpListener {
            incoming,
            state: watch::channel(ListenerState::default()).0,
            registry: self.shared.registry.subscribe(),
        };
        for worker in workers {
            let (reply, result) = oneshot::channel();
            worker
                .commands
                .send(Command::Listen {
                    port,
                    backlog,
                    options,
                    accepted: accepted.clone(),
                    state: listener.state.clone(),
                    reply,
                })
                .await
                .map_err(|_| disconnected())?;
            result.await.map_err(|_| disconnected())??;
        }
        Ok(listener)
    }

    /// Own the bridge command loop on this worker's LocalSet until group shutdown.
    ///
    /// Await this future in the application callback; returning the callback
    /// cancels its relays. The bridge uses bounded command/accept queues and the
    /// reactor's existing socket cap. It does not create threads or runtimes.
    pub async fn run(&self, worker: WorkerContext) -> anyhow::Result<()> {
        let (commands, mut received) = mpsc::channel(CHANNEL_CAPACITY);
        let mut error = None;
        self.shared.registry.send_modify(|state| {
            if state.failure.is_some() {
                error = Some(disconnected());
            } else if !self.shared.queues.contains(&worker.queue_id)
                || state
                    .workers
                    .iter()
                    .any(|entry| entry.queue == worker.queue_id)
            {
                error = Some(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "unexpected or duplicate bridge worker queue",
                ));
            } else {
                state.workers.push(Worker {
                    queue: worker.queue_id,
                    commands,
                });
                state.workers.sort_by_key(|entry| entry.queue);
            }
        });
        if let Some(error) = error {
            return Err(error.into());
        }
        let _registration = Registration(self.shared.clone());
        let (accepted, mut incoming) = mpsc::channel::<Accepted>(CHANNEL_CAPACITY);
        let mut tasks = JoinSet::new();
        loop {
            tokio::select! {
                biased;
                () = worker.shutdown.cancelled() => return Ok(()),
                error = worker.reactor.failed() => return Err(error.into()),
                result = tasks.join_next(), if !tasks.is_empty() => {
                    result.expect("nonempty bridge task set")
                        .map_err(|error| anyhow::anyhow!("XDP bridge task failed: {error}"))?;
                }
                Some(Accepted { stream, destination, mut stop }) = incoming.recv() => {
                    let result = stream_pair(stream, worker.queue_id, worker.reactor.clone());
                    tasks.spawn_local(async move {
                        match result {
                            Ok((handle, relay)) => {
                                let sent = tokio::select! {
                                    biased;
                                    () = stopped(&mut stop) => false,
                                    result = destination.send(Ok(handle)) => result.is_ok(),
                                };
                                if sent { relay.await; }
                            }
                            Err(error) => {
                                tokio::select! {
                                    biased;
                                    () = stopped(&mut stop) => {}
                                    _ = destination.send(Err(error)) => {}
                                }
                            }
                        }
                    });
                }
                Some(command) = received.recv() => match command {
                    Command::Connect { remote, options, mut reply } => {
                        let reactor = worker.reactor.clone();
                        let queue = worker.queue_id;
                        tasks.spawn_local(async move {
                            let result = tokio::select! {
                                biased;
                                () = reply.closed() => return,
                                result = TcpStream::connect(&reactor, remote, options) => result,
                            };
                            match result.and_then(|stream| stream_pair(stream, queue, reactor)) {
                                Ok((handle, relay)) => {
                                    if reply.send(Ok(handle)).is_ok() {
                                        relay.await;
                                    }
                                }
                                Err(error) => { let _ = reply.send(Err(error)); }
                            }
                        });
                    }
                    Command::Listen { port, backlog, options, accepted: destination, state, reply } => {
                        match TcpListener::bind(&worker.reactor, port, backlog, options) {
                            Ok(mut listener) => {
                                if reply.send(Ok(())).is_err() {
                                    continue;
                                }
                                let accepted = accepted.clone();
                                let mut stop = state.subscribe();
                                tasks.spawn_local(async move {
                                    loop {
                                        let result = tokio::select! {
                                            biased;
                                            () = stopped(&mut stop) => return,
                                            result = listener.accept() => result,
                                        };
                                        let stream = match result {
                                            Ok(stream) => stream,
                                            Err(error) => {
                                                state.send_modify(|state| {
                                                    state.failure.get_or_insert_with(|| Failure::from_error(&error));
                                                    state.stopped = true;
                                                });
                                                return;
                                            }
                                        };
                                        let item = Accepted {
                                            stream, destination: destination.clone(), stop: stop.clone(),
                                        };
                                        tokio::select! {
                                            biased;
                                            () = stopped(&mut stop) => return,
                                            result = accepted.send(item) => if result.is_err() { return; },
                                        }
                                    }
                                });
                            }
                            Err(error) => { let _ = reply.send(Err(error)); }
                        }
                    }
                    Command::Udp { port, peer, options, reply } => {
                        if reply.is_closed() { continue; }
                        let socket = match peer {
                            Some(peer) => crate::udp::UdpSocket::connect(&worker.reactor, peer, options),
                            None => crate::udp::UdpSocket::bind(&worker.reactor, port, options),
                        };
                        match socket.and_then(|socket| udp::pair(
                            socket, worker.queue_id, peer, options, worker.reactor.clone(),
                        )) {
                            Ok((handle, relay)) => {
                                if reply.send(Ok(handle)).is_ok() { tasks.spawn_local(relay); }
                            }
                            Err(error) => { let _ = reply.send(Err(error)); }
                        }
                    }
                },
            }
        }
    }
}

struct Registration(Arc<Shared>);

impl Drop for Registration {
    fn drop(&mut self) {
        self.0.registry.send_modify(|state| {
            state
                .failure
                .get_or_insert_with(|| Failure::from_error(&disconnected()));
            state.workers.clear();
        });
    }
}

enum Command {
    Udp {
        port: u16,
        peer: Option<SocketAddrV4>,
        options: crate::udp::UdpOptions,
        reply: oneshot::Sender<io::Result<BridgeUdpSocket>>,
    },
    Connect {
        remote: SocketAddrV4,
        options: TcpOptions,
        reply: oneshot::Sender<io::Result<BridgeTcpStream>>,
    },
    Listen {
        port: u16,
        backlog: usize,
        options: TcpOptions,
        accepted: mpsc::Sender<io::Result<BridgeTcpStream>>,
        state: watch::Sender<ListenerState>,
        reply: oneshot::Sender<io::Result<()>>,
    },
}

struct Accepted {
    stream: TcpStream,
    destination: mpsc::Sender<io::Result<BridgeTcpStream>>,
    stop: watch::Receiver<ListenerState>,
}

#[derive(Default)]
struct ListenerState {
    stopped: bool,
    failure: Option<Failure>,
}

async fn stopped(receiver: &mut watch::Receiver<ListenerState>) {
    receiver.wait_for(|state| state.stopped).await.ok();
}

/// A `Send` listener combining accepts from every configured worker.
///
/// Native accept errors terminate this listener across all workers and remain
/// available on subsequent accept calls. Already delivered streams keep running.
/// Connection-specific handoff errors do not terminate the listener.
pub struct BridgeTcpListener {
    incoming: mpsc::Receiver<io::Result<BridgeTcpStream>>,
    state: watch::Sender<ListenerState>,
    registry: watch::Receiver<Registry>,
}

impl BridgeTcpListener {
    /// Whether future accepts can no longer succeed. A failed handoff of one
    /// connection does not by itself terminate the listener.
    pub fn is_terminated(&self) -> bool {
        self.state.borrow().failure.is_some()
            || self.registry.borrow().failure.is_some()
            || (self.incoming.is_closed() && self.incoming.is_empty())
    }

    /// Wait for a connection handed off by a listening worker, or a listener or worker error.
    pub async fn accept(&mut self) -> io::Result<BridgeTcpStream> {
        let mut state = self.state.subscribe();
        tokio::select! {
            biased;
            failure = state.wait_for(|state| state.failure.is_some()) => {
                self.incoming.close();
                while let Ok(item) = self.incoming.try_recv() { drop(item); }
                Err(failure.expect("listener retains a state sender")
                    .failure.as_ref().expect("failure is set").error())
            }
            failure = self.registry.wait_for(|state| state.failure.is_some()) => {
                Err(failure.expect("listener retains a registry receiver")
                    .failure.as_ref().expect("failure is set").error())
            }
            result = self.incoming.recv() => result.unwrap_or_else(|| Err(disconnected())),
        }
    }
}

impl Drop for BridgeTcpListener {
    fn drop(&mut self) {
        self.state.send_modify(|state| state.stopped = true);
    }
}

enum Control {
    Flush {
        bytes: u64,
        close: bool,
        reply: oneshot::Sender<io::Result<()>>,
    },
}

struct Operation {
    close: bool,
    future: Pin<Box<dyn Future<Output = io::Result<()>> + Send>>,
}

/// A `Send` stream with two 16 KiB byte buffers and 4 KiB relay chunks.
///
/// Writes accept at most 4 KiB into the bounded bridge buffer. Flush acknowledges
/// all preceding bytes through the native TCP flush, not merely channel enqueue.
/// Close flushes then closes only the write half; reads remain available.
/// Dropping this handle cancels its relay. Reactor failure is not reported as EOF.
pub struct BridgeTcpStream {
    io: DuplexStream,
    controls: mpsc::Sender<Control>,
    operation: Option<Operation>,
    written: u64,
    write_closed: bool,
    failure: watch::Receiver<Option<Failure>>,
    failure_wait: Pin<Box<dyn Future<Output = Failure> + Send>>,
    peer_eof: Arc<AtomicBool>,
    cancel: Option<oneshot::Sender<()>>,
    local: SocketAddrV4,
    peer: SocketAddrV4,
    queue: u32,
}

impl BridgeTcpStream {
    /// Local IPv4 endpoint recorded when the relay was created.
    pub fn local_addr(&self) -> SocketAddrV4 {
        self.local
    }
    /// Remote IPv4 endpoint of the worker's TCP connection.
    pub fn peer_addr(&self) -> SocketAddrV4 {
        self.peer
    }
    /// Interface queue on which the native TCP stream lives.
    pub fn queue_id(&self) -> u32 {
        self.queue
    }

    /// Report a relay failure without waiting for a write acknowledgment.
    pub fn check(&self) -> io::Result<()> {
        match &*self.failure.borrow() {
            Some(failure) => Err(failure.error()),
            None => Ok(()),
        }
    }

    fn poll_operation(&mut self, cx: &mut Context<'_>, close: bool) -> Poll<io::Result<()>> {
        self.check()?;
        loop {
            if let Some(operation) = &mut self.operation {
                let result = std::task::ready!(operation.future.as_mut().poll(cx));
                let was_close = operation.close;
                self.operation = None;
                result?;
                self.write_closed |= was_close;
                if was_close || !close {
                    return Poll::Ready(Ok(()));
                }
            }
            if self.write_closed {
                return Poll::Ready(Ok(()));
            }
            let sender = self.controls.clone();
            let mut failure = self.failure.clone();
            let bytes = self.written;
            self.operation = Some(Operation {
                close,
                future: Box::pin(async move {
                    let (reply, result) = oneshot::channel();
                    let response = async {
                        sender
                            .send(Control::Flush {
                                bytes,
                                close,
                                reply,
                            })
                            .await
                            .map_err(|_| disconnected())?;
                        result.await.map_err(|_| disconnected())?
                    }
                    .await;
                    if response.is_err() {
                        let terminal = failure
                            .wait_for(|error| error.is_some())
                            .await
                            .expect("relay publishes failure before closing status");
                        return Err(terminal.as_ref().expect("failure is set").error());
                    }
                    response
                }),
            });
        }
    }
}

impl AsyncRead for BridgeTcpStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        if buffer.is_empty() {
            return Poll::Ready(Ok(0));
        }
        self.check()?;
        let mut read = ReadBuf::new(buffer);
        match Pin::new(&mut self.io).poll_read(cx, &mut read) {
            Poll::Ready(Ok(())) => {
                self.check()?;
                if read.filled().is_empty() && !self.peer_eof.load(Ordering::Acquire) {
                    let failure = std::task::ready!(self.failure_wait.as_mut().poll(cx));
                    return Poll::Ready(Err(failure.error()));
                }
                Poll::Ready(Ok(read.filled().len()))
            }
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl AsyncWrite for BridgeTcpStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        if data.is_empty() {
            return Poll::Ready(Ok(0));
        }
        self.check()?;
        if self.operation.is_some() {
            std::task::ready!(self.poll_operation(cx, false))?;
        }
        if self.write_closed {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "TCP write half is closed",
            )));
        }
        let length = data.len().min(CHUNK_SIZE);
        let remaining = u64::MAX - self.written;
        if remaining < length as u64 {
            return Poll::Ready(Err(io::Error::other("bridge byte counter overflow")));
        }
        match Pin::new(&mut self.io).poll_write(cx, &data[..length]) {
            Poll::Ready(Ok(length)) => {
                self.written += length as u64;
                Poll::Ready(Ok(length))
            }
            other => other,
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_operation(cx, false)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_operation(cx, true)
    }
}

impl Drop for BridgeTcpStream {
    fn drop(&mut self) {
        self.cancel.take();
    }
}

struct RelayGuard {
    status: watch::Sender<Option<Failure>>,
    completed: bool,
}

impl Drop for RelayGuard {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        self.status.send_if_modified(|failure| {
            if failure.is_none() {
                *failure = Some(Failure::from_error(&disconnected()));
                true
            } else {
                false
            }
        });
    }
}

fn stream_pair(
    stream: TcpStream,
    queue: u32,
    reactor: crate::runtime::ReactorHandle,
) -> io::Result<(BridgeTcpStream, impl Future<Output = ()>)> {
    let local = stream.local_addr()?;
    let peer = stream.peer_addr()?;
    Ok(relay_pair(stream, queue, local, peer, async move {
        reactor.failed().await
    }))
}

fn relay_pair<T>(
    stream: T,
    queue: u32,
    local: SocketAddrV4,
    peer: SocketAddrV4,
    failed: impl Future<Output = io::Error>,
) -> (BridgeTcpStream, impl Future<Output = ()>)
where
    T: AsyncRead + AsyncWrite + Unpin,
{
    let (io, pipe) = tokio::io::duplex(BUFFER_SIZE);
    let (controls, commands) = mpsc::channel(1);
    let (status, failure) = watch::channel::<Option<Failure>>(None);
    let mut terminal = status.subscribe();
    let failure_wait = Box::pin(async move {
        terminal
            .wait_for(|error| error.is_some())
            .await
            .expect("relay publishes cancellation before dropping status")
            .as_ref()
            .expect("failure is set")
            .clone()
    });
    let peer_eof = Arc::new(AtomicBool::new(false));
    let (cancel, cancelled) = oneshot::channel();
    let mut guard = RelayGuard {
        status: status.clone(),
        completed: false,
    };
    let handle = BridgeTcpStream {
        io,
        controls,
        operation: None,
        written: 0,
        write_closed: false,
        failure,
        failure_wait,
        peer_eof: peer_eof.clone(),
        cancel: Some(cancel),
        local,
        peer,
        queue,
    };
    let relay = async move {
        let (mut reader, mut writer) = stream.split();
        let (mut output, mut input) = tokio::io::split(pipe);
        let receiving = async {
            let mut buffer = [0; CHUNK_SIZE];
            loop {
                let length = reader.read(&mut buffer).await?;
                if length == 0 {
                    peer_eof.store(true, Ordering::Release);
                    tokio::io::AsyncWriteExt::shutdown(&mut input).await?;
                    return Ok::<(), io::Error>(());
                }
                tokio::io::AsyncWriteExt::write_all(&mut input, &buffer[..length]).await?;
            }
        };
        let sending = send_loop(&mut writer, &mut output, commands);
        let result = tokio::select! {
            biased;
            error = failed => Err(error),
            _ = cancelled => Err(disconnected()),
            result = async { tokio::try_join!(receiving, sending).map(|_| ()) } => result,
        };
        match result {
            Ok(()) => {
                // Successful EOF/half-close is distinct from task cancellation.
                guard.completed = true;
            }
            Err(error) => {
                status.send_replace(Some(Failure::from_error(&error)));
            }
        }
        drop(guard);
    };
    (handle, relay)
}

async fn send_loop(
    writer: &mut (impl AsyncWrite + Unpin),
    output: &mut (impl TokioRead + Unpin),
    mut commands: mpsc::Receiver<Control>,
) -> io::Result<()> {
    let mut forwarded = 0u64;
    let mut buffer = [0; CHUNK_SIZE];
    loop {
        tokio::select! {
            biased;
            command = commands.recv() => {
                let Some(Control::Flush { bytes, close, reply }) = command else {
                    return Err(disconnected());
                };
                while forwarded < bytes {
                    let limit = (bytes - forwarded).min(CHUNK_SIZE as u64) as usize;
                    let length = tokio::io::AsyncReadExt::read(output, &mut buffer[..limit]).await?;
                    if length == 0 { return Err(disconnected()); }
                    writer.write_all(&buffer[..length]).await?;
                    forwarded += length as u64;
                }
                if close { writer.close().await?; } else { writer.flush().await?; }
                let _ = reply.send(Ok(()));
                if close { return Ok(()); }
            }
            result = tokio::io::AsyncReadExt::read(output, &mut buffer) => {
                let length = result?;
                if length == 0 { return Err(disconnected()); }
                writer.write_all(&buffer[..length]).await?;
                forwarded += length as u64;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::task::AtomicWaker;
    use std::{
        future::poll_fn,
        sync::atomic::{AtomicBool, Ordering},
    };
    use tokio_util::compat::{Compat, TokioAsyncReadCompatExt};

    #[tokio::test(flavor = "current_thread")]
    async fn udp_send_waits_for_native_capacity_and_cancelled_send_is_not_enqueued() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let mut network = Network::new(0, crate::tcp::PortRegistry::default());
                let options = crate::udp::UdpOptions {
                    tx_packets: 1,
                    ..crate::udp::UdpOptions::default()
                };
                let native = crate::udp::UdpSocket::bind(&network.reactor, 9000, options).unwrap();
                let (socket, relay) =
                    udp::pair(native, 0, None, options, network.reactor.clone()).unwrap();
                let task = tokio::task::spawn_local(relay);
                let mut peer =
                    crate::udp::UdpSocket::bind(&network.reactor, 9001, options).unwrap();
                let remote = peer.local_addr().unwrap();
                peer.try_send_to(b"warmup", socket.local_addr()).unwrap();
                for _ in 0..4 {
                    network.tick();
                    tokio::task::yield_now().await;
                }
                socket.recv_from(&mut [0; 6]).await.unwrap();
                peer.try_send_to(b"incoming", socket.local_addr()).unwrap();
                network.tick();
                assert_eq!(socket.send_to(&[], remote).await.unwrap(), 0);
                let mut pending = Box::pin(socket.send_to(b"cancelled", remote));
                let mut cx = Context::from_waker(std::task::Waker::noop());
                assert!(pending.as_mut().poll(&mut cx).is_pending());
                tokio::task::yield_now().await;
                assert!(pending.as_mut().poll(&mut cx).is_pending());
                {
                    let mut shared = network.reactor.shared.borrow_mut();
                    let crate::runtime::Shared {
                        interface, sockets, ..
                    } = &mut *shared;
                    interface.poll_ingress_single(
                        smoltcp::time::Instant::from_millis(network.millis + 1),
                        &mut network.device,
                        sockets,
                    );
                }
                let mut incoming = [0; 8];
                assert_eq!(socket.recv_from(&mut incoming).await.unwrap().0, 8);
                assert_eq!(&incoming, b"incoming");
                assert!(
                    pending.as_mut().poll(&mut cx).is_pending(),
                    "RX must progress while native TX is full"
                );
                drop(pending);
                for _ in 0..4 {
                    network.tick();
                    tokio::task::yield_now().await;
                }
                assert_eq!(peer.try_recv_from(&mut []).unwrap().0, 0);
                assert_eq!(
                    peer.try_recv_from(&mut [0; 32]).unwrap_err().kind(),
                    io::ErrorKind::WouldBlock
                );
                assert_eq!(socket.send_to(b"valid", remote).await.unwrap(), 5);
                for _ in 0..4 {
                    network.tick();
                    tokio::task::yield_now().await;
                }
                let mut bytes = [0; 5];
                assert_eq!(peer.try_recv_from(&mut bytes).unwrap().0, 5);
                assert_eq!(&bytes, b"valid");
                let invalid = SocketAddrV4::new(*remote.ip(), 0);
                assert_eq!(
                    socket.send_to(b"x", invalid).await.unwrap_err().kind(),
                    io::ErrorKind::InvalidInput
                );
                assert_eq!(
                    socket
                        .send_to(&vec![0; crate::udp::MAX_DATAGRAM_SIZE + 1], remote)
                        .await
                        .unwrap_err()
                        .kind(),
                    io::ErrorKind::InvalidInput
                );
                drop(socket);
                task.await.unwrap();
                assert_eq!(network.reactor.socket_count(), 1);
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn udp_receive_counts_bridge_overflow_preserves_metadata_and_consumes_truncation() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let mut network = Network::new(0, crate::tcp::PortRegistry::default());
                let options = crate::udp::UdpOptions::default();
                let native = crate::udp::UdpSocket::bind(&network.reactor, 9000, options).unwrap();
                let (socket, relay) =
                    udp::pair(native, 0, None, options, network.reactor.clone()).unwrap();
                let task = tokio::task::spawn_local(relay);
                let mut peer =
                    crate::udp::UdpSocket::bind(&network.reactor, 9001, options).unwrap();
                for index in 0..CHANNEL_CAPACITY + 2 {
                    peer.try_send_to(&[index as u8; 2], socket.local_addr())
                        .unwrap();
                    for _ in 0..4 {
                        network.tick();
                        tokio::task::yield_now().await;
                    }
                }
                assert_eq!(socket.statistics().rx_dropped, 2);
                assert_eq!(
                    socket.recv_from(&mut [0; 1]).await.unwrap_err().kind(),
                    io::ErrorKind::InvalidData
                );
                for index in 1..CHANNEL_CAPACITY {
                    let mut bytes = [0; 2];
                    let (length, metadata) = socket.recv_from_with_meta(&mut bytes).await.unwrap();
                    assert_eq!(length, 2);
                    assert_eq!(bytes, [index as u8; 2]);
                    assert_eq!(metadata.endpoint.port, 9001);
                    assert_eq!(
                        metadata.local_address,
                        Some((*socket.local_addr().ip()).into())
                    );
                }
                let mut bytes = [0; 1];
                let mut pending = Box::pin(socket.recv_from(&mut bytes));
                assert!(
                    pending
                        .as_mut()
                        .poll(&mut Context::from_waker(std::task::Waker::noop()))
                        .is_pending()
                );
                drop(pending);
                peer.try_send_to(&[], socket.local_addr()).unwrap();
                for _ in 0..4 {
                    network.tick();
                    tokio::task::yield_now().await;
                }
                assert_eq!(
                    socket.recv_from(&mut []).await.unwrap(),
                    (0, peer.local_addr().unwrap())
                );
                drop(socket);
                task.await.unwrap();
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn udp_bridge_guards_filters_fixed_peers_and_wakes_concurrent_receives_on_failure() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let mut network = Network::new(0, crate::tcp::PortRegistry::default());
                let bridge = XdpBridge::new([0]).unwrap();
                let workers = bridge.clone();
                let context = network.context(0);
                let worker = tokio::task::spawn_local(async move { workers.run(context).await });
                bridge.wait_ready().await.unwrap();
                let options = crate::udp::UdpOptions::default();
                network.reactor.shared.borrow_mut().udp_supported = false;
                let remote = SocketAddrV4::new("192.0.2.2".parse().unwrap(), 9001);
                assert_eq!(
                    bridge.bind_udp(9000, options).await.err().unwrap().kind(),
                    io::ErrorKind::Unsupported
                );
                assert_eq!(
                    bridge
                        .connect_udp(remote, options)
                        .await
                        .err()
                        .unwrap()
                        .kind(),
                    io::ErrorKind::Unsupported
                );
                assert_eq!(network.reactor.socket_count(), 0);
                network.reactor.shared.borrow_mut().udp_supported = true;
                let socket = Arc::new(bridge.connect_udp(remote, options).await.unwrap());
                let mut peer =
                    crate::udp::UdpSocket::bind(&network.reactor, 9001, options).unwrap();
                let mut foreign =
                    crate::udp::UdpSocket::bind(&network.reactor, 9002, options).unwrap();
                assert_eq!(
                    socket
                        .send_to(b"wrong", foreign.local_addr().unwrap())
                        .await
                        .unwrap_err()
                        .kind(),
                    io::ErrorKind::InvalidInput
                );
                foreign
                    .try_send_to(b"foreign", socket.local_addr())
                    .unwrap();
                peer.try_send_to(b"y", socket.local_addr()).unwrap();
                for _ in 0..4 {
                    network.tick();
                    tokio::task::yield_now().await;
                }
                let mut byte = [0; 1];
                assert_eq!(socket.recv(&mut byte).await.unwrap(), 1);
                assert_eq!(&byte, b"y");
                let mut receives = Vec::new();
                for _ in 0..2 {
                    let socket = socket.clone();
                    receives.push(tokio::spawn(async move { socket.recv(&mut [0; 1]).await }));
                }
                tokio::task::yield_now().await;
                network
                    .reactor
                    .shared
                    .borrow_mut()
                    .fail("UDP bridge failure".into());
                for receive in receives {
                    assert_eq!(
                        receive.await.unwrap().unwrap_err().kind(),
                        io::ErrorKind::BrokenPipe
                    );
                }
                assert!(worker.await.unwrap().is_err());
            })
            .await;
    }

    struct Network {
        reactor: crate::runtime::ReactorHandle,
        device: smoltcp::phy::Loopback,
        millis: i64,
    }

    impl Network {
        fn new(queue: u32, ports: crate::tcp::PortRegistry) -> Self {
            use smoltcp::{
                iface::{Config, Interface},
                phy::{Loopback, Medium},
                time::Instant,
                wire::EthernetAddress,
            };
            let mut device = Loopback::new(Medium::Ethernet);
            let mut interface = Interface::new(
                Config::new(EthernetAddress([2, 0, 0, 0, 0, 2]).into()),
                &mut device,
                Instant::ZERO,
            );
            interface.update_ip_addrs(|addresses| {
                addresses.push("192.0.2.2/24".parse().unwrap()).unwrap();
            });
            Self {
                reactor: crate::runtime::ReactorHandle {
                    shared: std::rc::Rc::new(std::cell::RefCell::new(
                        crate::runtime::Shared::with_ports(interface, queue, ports),
                    )),
                },
                device,
                millis: 0,
            }
        }

        fn context(&self, queue: u32) -> WorkerContext {
            WorkerContext {
                queue_id: queue,
                reactor: self.reactor.clone(),
                shutdown: crate::ShutdownHandle::default(),
            }
        }

        fn tick(&mut self) {
            self.millis += 1;
            let mut shared = self.reactor.shared.borrow_mut();
            let crate::runtime::Shared {
                interface, sockets, ..
            } = &mut *shared;
            interface.poll(
                smoltcp::time::Instant::from_millis(self.millis),
                &mut self.device,
                sockets,
            );
            shared.reap().unwrap();
        }

        async fn connect(&mut self, full: bool) -> (TcpStream, Option<TcpListener>) {
            let reactor = self.reactor.clone();
            let mut connect = Box::pin(TcpStream::connect(
                &reactor,
                SocketAddrV4::new("192.0.2.2".parse().unwrap(), 8000),
                TcpOptions::default(),
            ));
            assert!(
                connect
                    .as_mut()
                    .poll(&mut Context::from_waker(std::task::Waker::noop()))
                    .is_pending()
            );
            let filler = full.then(|| {
                TcpListener::bind(
                    &reactor,
                    8002,
                    crate::runtime::MAX_SOCKETS - reactor.socket_count(),
                    TcpOptions {
                        buffer_size: 64,
                        ..TcpOptions::default()
                    },
                )
                .unwrap()
            });
            for _ in 0..32 {
                self.tick();
                tokio::task::yield_now().await;
                if let Poll::Ready(result) = connect
                    .as_mut()
                    .poll(&mut Context::from_waker(std::task::Waker::noop()))
                {
                    let stream = result.unwrap();
                    for _ in 0..4 {
                        self.tick();
                        tokio::task::yield_now().await;
                    }
                    return (stream, filler);
                }
            }
            panic!("native loopback handshake failed");
        }
    }

    async fn listener<F: Future<Output = anyhow::Result<()>>>(
        bridge: &TcpBridge,
        workers: &mut [Pin<Box<F>>],
    ) -> BridgeTcpListener {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        for worker in &mut *workers {
            assert!(worker.as_mut().poll(&mut cx).is_pending());
        }
        let mut listening = Box::pin(bridge.listen(8000, 1, TcpOptions::default()));
        for worker in workers {
            assert!(listening.as_mut().poll(&mut cx).is_pending());
            assert!(worker.as_mut().poll(&mut cx).is_pending());
        }
        listening.await.unwrap()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reset_during_handoff_returns_accept_error_and_worker_serves_next_connection() {
        tokio::task::LocalSet::new().run_until(async {
            let mut network = Network::new(0, crate::tcp::PortRegistry::default());
            let bridge = TcpBridge::new([0]).unwrap();
            let mut workers = [Box::pin(bridge.run(network.context(0)))];
            let mut listener = listener(&bridge, &mut workers).await;
            let (client, _) = network.connect(false).await;
            let client_port = client.local_addr().unwrap().port();
            {
                let mut shared = network.reactor.shared.borrow_mut();
                assert_eq!(shared.sockets.iter().filter(|(_, socket)| {
                    matches!(socket, smoltcp::socket::Socket::Tcp(socket)
                        if socket.state() == smoltcp::socket::tcp::State::Listen)
                }).count(), 1, "accept task must have installed its replacement");
                let (_, socket) = shared.sockets.iter_mut().find(|(_, socket)| {
                    matches!(socket, smoltcp::socket::Socket::Tcp(socket)
                        if socket.local_endpoint().is_some_and(|endpoint| endpoint.port == client_port))
                }).unwrap();
                let smoltcp::socket::Socket::Tcp(socket) = socket else { unreachable!() };
                socket.abort();
            }
            for _ in 0..4 { network.tick(); }
            let mut cx = Context::from_waker(std::task::Waker::noop());
            assert!(workers[0].as_mut().poll(&mut cx).is_pending());
            tokio::task::yield_now().await;
            assert_eq!(listener.accept().await.err().unwrap().kind(), io::ErrorKind::NotConnected);
            assert!(!listener.is_terminated());
            bridge.wait_ready().await.unwrap();
            drop(client);
            let (next, _) = network.connect(false).await;
            assert!(workers[0].as_mut().poll(&mut cx).is_pending());
            tokio::task::yield_now().await;
            let stream = listener.accept().await.unwrap();
            assert_eq!(stream.peer_addr().port(), next.local_addr().unwrap().port());
        }).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn oom_terminates_all_listener_workers_but_preserves_delivered_streams() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let ports = crate::tcp::PortRegistry::default();
                let mut first = Network::new(0, ports.clone());
                let mut second = Network::new(1, ports);
                let bridge = TcpBridge::new([0, 1]).unwrap();
                let mut workers = [
                    Box::pin(bridge.run(first.context(0))),
                    Box::pin(bridge.run(second.context(1))),
                ];
                let mut listener = listener(&bridge, &mut workers).await;
                let (mut client, _) = second.connect(false).await;
                let mut cx = Context::from_waker(std::task::Waker::noop());
                assert!(workers[1].as_mut().poll(&mut cx).is_pending());
                tokio::task::yield_now().await;
                let mut delivered = listener.accept().await.unwrap();
                let (exhausted_client, filler) = first.connect(true).await;
                assert_eq!(
                    listener.accept().await.err().unwrap().kind(),
                    io::ErrorKind::OutOfMemory
                );
                assert!(listener.is_terminated());
                for _ in 0..8 {
                    tokio::task::yield_now().await;
                    first.tick();
                    second.tick();
                }
                drop(filler);
                drop(exhausted_client);
                for _ in 0..8 {
                    first.tick();
                }
                for network in [&first, &second] {
                    assert!(
                        !network
                            .reactor
                            .shared
                            .borrow()
                            .sockets
                            .iter()
                            .any(|(_, socket)| {
                                matches!(socket, smoltcp::socket::Socket::Tcp(socket)
                        if socket.state() == smoltcp::socket::tcp::State::Listen)
                            }),
                        "terminal listener still accepting on a worker"
                    );
                }
                assert_eq!(
                    listener.accept().await.err().unwrap().kind(),
                    io::ErrorKind::OutOfMemory
                );
                for worker in &mut workers {
                    assert!(worker.as_mut().poll(&mut cx).is_pending());
                }
                bridge.wait_ready().await.unwrap();
                client.write_all(b"live").await.unwrap();
                for _ in 0..8 {
                    second.tick();
                    tokio::task::yield_now().await;
                }
                let mut buffer = [0; 4];
                delivered.read_exact(&mut buffer).await.unwrap();
                assert_eq!(&buffer, b"live");
            })
            .await;
    }

    #[derive(Default)]
    struct Gate {
        acknowledged: AtomicBool,
        waker: AtomicWaker,
    }

    struct NativeIo {
        inner: Compat<DuplexStream>,
        gate: Arc<Gate>,
    }

    impl AsyncRead for NativeIo {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buffer: &mut [u8],
        ) -> Poll<io::Result<usize>> {
            Pin::new(&mut self.inner).poll_read(cx, buffer)
        }
    }

    impl AsyncWrite for NativeIo {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            data: &[u8],
        ) -> Poll<io::Result<usize>> {
            Pin::new(&mut self.inner).poll_write(cx, data)
        }
        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.gate.waker.register(cx.waker());
            if self.gate.acknowledged.load(Ordering::SeqCst) {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        }
        fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            std::task::ready!(self.as_mut().poll_flush(cx))?;
            Pin::new(&mut self.inner).poll_close(cx)
        }
    }

    fn pair(
        failed: impl Future<Output = io::Error>,
    ) -> (
        BridgeTcpStream,
        impl Future<Output = ()>,
        DuplexStream,
        Arc<Gate>,
    ) {
        let (native, peer) = tokio::io::duplex(CHUNK_SIZE);
        let gate = Arc::new(Gate::default());
        let address = SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 8000);
        let (handle, relay) = relay_pair(
            NativeIo {
                inner: native.compat(),
                gate: gate.clone(),
            },
            0,
            address,
            address,
            failed,
        );
        (handle, relay, peer, gate)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn bounded_partial_writes_and_cancelled_relay_are_not_eof() {
        let (mut stream, relay, _peer, _gate) = pair(std::future::pending());
        let data = [1; CHUNK_SIZE * 2];
        let mut cx = Context::from_waker(std::task::Waker::noop());
        for _ in 0..BUFFER_SIZE / CHUNK_SIZE {
            assert!(matches!(
                Pin::new(&mut stream).poll_write(&mut cx, &data),
                Poll::Ready(Ok(CHUNK_SIZE))
            ));
        }
        assert!(
            Pin::new(&mut stream)
                .poll_write(&mut cx, &data)
                .is_pending()
        );
        drop(relay);
        let mut buffer = [0; 1];
        assert_eq!(
            stream.read(&mut buffer).await.unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
        assert_eq!(
            stream.flush().await.unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn flush_waits_for_native_ack_and_half_close_keeps_response_readable() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let (mut stream, relay, mut peer, gate) = pair(std::future::pending());
                let task = tokio::task::spawn_local(relay);
                stream.write_all(b"request").await.unwrap();
                let mut request = [0; 7];
                tokio::io::AsyncReadExt::read_exact(&mut peer, &mut request)
                    .await
                    .unwrap();
                assert_eq!(&request, b"request");
                poll_fn(|cx| {
                    assert!(Pin::new(&mut stream).poll_flush(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                // Cancelling that flush preserves its receipt and ordering.
                gate.acknowledged.store(true, Ordering::SeqCst);
                gate.waker.wake();
                stream.flush().await.unwrap();
                stream.close().await.unwrap();
                let mut byte = [0];
                assert_eq!(
                    tokio::io::AsyncReadExt::read(&mut peer, &mut byte)
                        .await
                        .unwrap(),
                    0
                );
                tokio::io::AsyncWriteExt::write_all(&mut peer, b"response")
                    .await
                    .unwrap();
                tokio::io::AsyncWriteExt::shutdown(&mut peer).await.unwrap();
                let mut response = Vec::new();
                stream.read_to_end(&mut response).await.unwrap();
                assert_eq!(response, b"response");
                assert_eq!(
                    stream.write(b"late").await.unwrap_err().kind(),
                    io::ErrorKind::BrokenPipe
                );
                task.await.unwrap();
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reactor_failure_wakes_pending_io_with_the_cause() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let (failure, signal) = oneshot::channel();
                let (mut stream, relay, _peer, _gate) = pair(async {
                    signal.await.unwrap();
                    io::Error::new(io::ErrorKind::BrokenPipe, "deliberate reactor failure")
                });
                let task = tokio::task::spawn_local(relay);
                let mut buffer = [0; 1];
                poll_fn(|cx| {
                    assert!(
                        Pin::new(&mut stream)
                            .poll_read(cx, &mut buffer)
                            .is_pending()
                    );
                    Poll::Ready(())
                })
                .await;
                failure.send(()).unwrap();
                let error = stream.read(&mut buffer).await.unwrap_err();
                assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
                assert!(error.to_string().contains("deliberate reactor failure"));
                task.await.unwrap();
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reactor_failure_interrupts_a_relay_with_full_receive_buffer() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let (failure, signal) = oneshot::channel();
                let (mut stream, relay, mut peer, gate) = pair(async {
                    signal.await.unwrap();
                    io::Error::new(io::ErrorKind::BrokenPipe, "full-buffer failure")
                });
                let task = tokio::task::spawn_local(relay);
                gate.acknowledged.store(true, Ordering::SeqCst);
                stream.close().await.unwrap();
                tokio::io::AsyncWriteExt::write_all(&mut peer, &vec![1; BUFFER_SIZE + CHUNK_SIZE])
                    .await
                    .unwrap();
                failure.send(()).unwrap();
                task.await.unwrap();
                let mut bytes = [0; 1];
                assert!(
                    stream
                        .read(&mut bytes)
                        .await
                        .unwrap_err()
                        .to_string()
                        .contains("full-buffer failure")
                );
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_connect_and_listen_roll_back_native_sockets() {
        use crate::runtime::{ReactorHandle, Shared};
        use smoltcp::{
            iface::{Config, Interface},
            phy::{Device, Loopback, Medium, TxToken},
            time::Instant,
            wire::{
                ArpOperation, ArpPacket, ArpRepr, EthernetAddress, EthernetFrame, EthernetProtocol,
            },
        };
        use std::{cell::RefCell, rc::Rc};

        tokio::task::LocalSet::new()
            .run_until(async {
                let mut device = Loopback::new(Medium::Ethernet);
                let mut interface = Interface::new(
                    Config::new(EthernetAddress([2, 0, 0, 0, 0, 2]).into()),
                    &mut device,
                    Instant::ZERO,
                );
                interface.update_ip_addrs(|addresses| {
                    addresses.push("192.0.2.2/24".parse().unwrap()).unwrap();
                });
                device
                    .transmit(Instant::ZERO)
                    .unwrap()
                    .consume(42, |bytes| {
                        let mut frame = EthernetFrame::new_unchecked(bytes);
                        frame.set_dst_addr(EthernetAddress([2, 0, 0, 0, 0, 2]));
                        frame.set_src_addr(EthernetAddress([2, 0, 0, 0, 0, 1]));
                        frame.set_ethertype(EthernetProtocol::Arp);
                        ArpRepr::EthernetIpv4 {
                            operation: ArpOperation::Reply,
                            source_hardware_addr: frame.src_addr(),
                            source_protocol_addr: "192.0.2.1".parse().unwrap(),
                            target_hardware_addr: frame.dst_addr(),
                            target_protocol_addr: "192.0.2.2".parse().unwrap(),
                        }
                        .emit(&mut ArpPacket::new_unchecked(frame.payload_mut()));
                    });
                let reactor = ReactorHandle {
                    shared: Rc::new(RefCell::new(Shared::new(interface))),
                };
                let bridge = TcpBridge::new([0]).unwrap();
                let workers = bridge.clone();
                let shutdown = crate::ShutdownHandle::default();
                let context = WorkerContext {
                    queue_id: 0,
                    reactor: reactor.clone(),
                    shutdown: shutdown.clone(),
                };
                let worker = tokio::task::spawn_local(async move { workers.run(context).await });
                bridge.wait_ready().await.unwrap();
                let remote = SocketAddrV4::new("192.0.2.1".parse().unwrap(), 8001);
                let mut connect = Box::pin(bridge.connect(remote, TcpOptions::default()));
                poll_fn(|cx| {
                    assert!(connect.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                tokio::task::yield_now().await;
                assert_eq!(reactor.socket_count(), 1);
                drop(connect);
                for millis in 1..=8 {
                    tokio::task::yield_now().await;
                    let mut shared = reactor.shared.borrow_mut();
                    let Shared {
                        interface, sockets, ..
                    } = &mut *shared;
                    interface.poll(Instant::from_millis(millis), &mut device, sockets);
                    shared.reap().unwrap();
                }
                assert_eq!(reactor.socket_count(), 0);
                let mut listen = Box::pin(bridge.listen(8000, 1, TcpOptions::default()));
                poll_fn(|cx| {
                    assert!(listen.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                tokio::task::yield_now().await;
                assert_eq!(reactor.socket_count(), 1);
                drop(listen);
                for millis in 9..=16 {
                    tokio::task::yield_now().await;
                    let mut shared = reactor.shared.borrow_mut();
                    let Shared {
                        interface, sockets, ..
                    } = &mut *shared;
                    interface.poll(Instant::from_millis(millis), &mut device, sockets);
                    shared.reap().unwrap();
                }
                assert_eq!(reactor.socket_count(), 0);
                shutdown.request();
                worker.await.unwrap().unwrap();
                assert_eq!(
                    bridge.wait_ready().await.unwrap_err().kind(),
                    io::ErrorKind::BrokenPipe
                );
            })
            .await;
    }
}
