use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    future::poll_fn,
    io,
    net::SocketAddrV4,
    pin::Pin,
    rc::{Rc, Weak},
    task::{Context, Poll},
    time::{Duration, Instant},
};

use bytes::Bytes;
use hyper::{
    Request, Response,
    body::{Body, Frame, Incoming, SizeHint},
};
use tokio::sync::{Mutex, Notify, oneshot};
use xdp_net::runtime::ReactorHandle;

use crate::{BoxError, ClientConfig, Connection, Error, HttpVersion, XdpHttpClient};

/// Hyper-util-style idle cache settings, not active connection limits.
///
/// Defaults are a 90-second idle timeout and unlimited idle connections per
/// origin. Zero `max_idle_per_host` disables caching/sharing; zero timeout
/// discards connections as soon as they become idle. There is no additional
/// global/live connection cap or cross-origin LRU eviction. Native reactor
/// socket limits and TCP timeout options still apply.
/// Positive idle timeouts require a timer-enabled Tokio runtime; XdpApp provides
/// one. Collection is periodic, and expired entries are also removed on checkout.
#[derive(Clone, Copy, Debug)]
pub struct PoolConfig {
    pub idle_timeout: Option<Duration>,
    pub max_idle_per_host: usize,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            idle_timeout: Some(Duration::from_secs(90)),
            max_idle_per_host: usize::MAX,
        }
    }
}

/// A cloneable worker-local HTTP pool with no automatic request retries.
///
/// Requests use the same URI rules as `XdpHttpClient::request`. HTTP/1 leases
/// remain exclusive through response-body completion. HTTP/2 shares one
/// connection per origin, including concurrent first requests. Idle timers
/// never expire connections with active requests or response bodies.
/// An early completed response does not make a still-running upload idle.
#[derive(Clone)]
pub struct ConnectionPool {
    client: Rc<XdpHttpClient>,
    shared: Rc<Shared>,
}

impl ConnectionPool {
    pub fn new(reactor: ReactorHandle) -> Self {
        Self::build(reactor, ClientConfig::default(), PoolConfig::default())
    }

    pub fn with_config(
        reactor: ReactorHandle,
        client: ClientConfig,
        pool: PoolConfig,
    ) -> io::Result<Self> {
        if let Some(timeout) = pool.idle_timeout
            && Instant::now().checked_add(timeout).is_none()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "pool idle timeout exceeds the clock range",
            ));
        }
        Ok(Self::build(reactor, client, pool))
    }

    fn build(reactor: ReactorHandle, client: ClientConfig, pool: PoolConfig) -> Self {
        Self {
            client: Rc::new(XdpHttpClient::with_config(reactor, client)),
            shared: Shared::new(pool),
        }
    }

    /// Dispatch once, returning a body that retains the connection lease.
    ///
    /// Closed cached connections are removed before dispatch. Native allocation
    /// failures are returned immediately, without evicting other origins.
    /// Cancelling a request or dropping an incomplete body retires HTTP/1;
    /// HTTP/2 cancels only that stream. Errors after dispatch are never retried.
    pub async fn request<B>(&self, mut request: Request<B>) -> Result<Response<PooledBody>, Error>
    where
        B: Body<Data = Bytes> + 'static,
        B::Error: Into<BoxError>,
    {
        self.client.check_protocol()?;
        let version = self.client.config.http_version;
        let remote = crate::client::prepare_request(&mut request, version)?;
        let epoch = self.shared.epoch.borrow().clone();
        loop {
            let cache = self.shared.enabled() && Rc::ptr_eq(&epoch, &self.shared.epoch.borrow());
            let (lease, reused) =
                if let Some(entry) = cache.then(|| self.shared.pick(remote, version)).flatten() {
                    (Lease::new(&self.shared, entry), true)
                } else {
                    let connecting = if cache && version != HttpVersion::Http1 {
                        match self.shared.begin_connect(remote) {
                            Connecting::Wait(notify) => {
                                notify.notified().await;
                                continue;
                            }
                            Connecting::Owner(guard) => Some(guard),
                        }
                    } else {
                        None
                    };
                    let connection = self.client.connect(remote).await?;
                    let entry = self.shared.insert(remote, connection, &epoch);
                    let lease = Lease::new(&self.shared, entry);
                    drop(connecting);
                    (lease, false)
                };
            // Serialize readiness and dispatch, not the owned response futures.
            let mut slot = lease.entry.connection.lock().await;
            let connection = slot
                .as_mut()
                .expect("active pool lease retains its connection");
            if let Err(error) = poll_fn(|cx| connection.poll_ready(cx)).await {
                drop(slot);
                self.shared.retire(&lease.entry);
                if !reused {
                    return Err(Error::Http(error));
                }
                tracing::debug!(peer = %remote, %error, "discarding closed pooled HTTP connection");
                drop(lease);
                continue;
            }
            let request = request.map(|body| UploadBody::new(body, &self.shared, &lease.entry));
            let response = connection.send_request(request);
            drop(slot);
            let response = response.await.map_err(Error::Http)?;
            return Ok(response.map(|inner| PooledBody::new(inner, lease)));
        }
    }

    /// Remove cached connections without cancelling active requests/bodies.
    ///
    /// Those requests, including pending dials, cannot re-enter the cache.
    /// Clear affects all clones. Dropping the last pool clone has the same
    /// lifetime behavior; native TCP cleanup remains asynchronous.
    pub fn clear(&self) {
        self.shared.clear();
    }
}

/// A response body retaining its pooled connection through EOF or cancellation.
///
/// Implements the usual Hyper Body trait, preserving incoming errors, frames,
/// trailers and size hints. Consume it with `http_body_util::BodyExt` as usual.
pub struct PooledBody {
    inner: Incoming,
    lease: Option<Lease>,
}

impl PooledBody {
    fn new(inner: Incoming, mut lease: Lease) -> Self {
        let lease = if inner.is_end_stream() {
            lease.finish(true);
            None
        } else {
            Some(lease)
        };
        Self { inner, lease }
    }
}

impl Body for PooledBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let result = Pin::new(&mut self.inner).poll_frame(cx);
        let complete = match &result {
            Poll::Ready(None) => Some(true),
            Poll::Ready(Some(Err(_))) => Some(false),
            Poll::Ready(Some(Ok(_))) if self.inner.is_end_stream() => Some(true),
            _ => None,
        };
        if let Some(complete) = complete
            && let Some(mut lease) = self.lease.take()
        {
            lease.finish(complete);
        }
        result
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

struct UploadBody<B> {
    inner: Pin<Box<B>>,
    activity: Option<UploadActivity>,
    failed: bool,
}

impl<B: Body<Data = Bytes>> UploadBody<B> {
    fn new(inner: B, shared: &Rc<Shared>, entry: &Rc<Entry>) -> Self {
        let activity = if inner.is_end_stream() {
            None
        } else {
            entry.active.set(entry.active.get() + 1);
            Some(UploadActivity {
                shared: Rc::downgrade(shared),
                entry: Rc::downgrade(entry),
            })
        };
        Self {
            inner: Box::pin(inner),
            activity,
            failed: false,
        }
    }
}

impl<B: Body<Data = Bytes>> Body for UploadBody<B> {
    type Data = Bytes;
    type Error = B::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, B::Error>>> {
        let result = self.inner.as_mut().poll_frame(cx);
        if matches!(result, Poll::Ready(Some(Err(_)))) {
            self.failed = true;
        }
        result
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

impl<B> Drop for UploadBody<B> {
    fn drop(&mut self) {
        if let Some(activity) = self.activity.take()
            && let Some(entry) = activity.entry.upgrade()
        {
            release(&activity.shared, &entry, !self.failed);
        }
    }
}

struct UploadActivity {
    shared: Weak<Shared>,
    // The driver owns the request body; a strong entry would form a cycle through
    // its sender. Hyper retains the active pipe independently after pool clear.
    entry: Weak<Entry>,
}

struct Entry {
    remote: SocketAddrV4,
    version: HttpVersion,
    connection: Mutex<Option<Connection>>,
    active: Cell<usize>,
    idle_since: Cell<Option<Instant>>,
    cached: Cell<bool>,
}

impl Entry {
    fn retire(&self) {
        self.cached.set(false);
        if self.active.get() == 0
            && let Ok(mut slot) = self.connection.try_lock()
        {
            slot.take();
        }
        // A cancelled checkout can still hold the lock during teardown. Once
        // removed from the cache, its remaining owners release the connection.
    }
}

struct Shared {
    config: PoolConfig,
    entries: RefCell<HashMap<SocketAddrV4, Vec<Rc<Entry>>>>,
    connecting: RefCell<HashMap<SocketAddrV4, Rc<Notify>>>,
    epoch: RefCell<Rc<()>>,
    reaper: RefCell<Option<oneshot::Sender<()>>>,
}

impl Shared {
    fn new(config: PoolConfig) -> Rc<Self> {
        Rc::new(Self {
            config,
            entries: RefCell::new(HashMap::new()),
            connecting: RefCell::new(HashMap::new()),
            epoch: RefCell::new(Rc::new(())),
            reaper: RefCell::new(None),
        })
    }

    fn enabled(&self) -> bool {
        self.config.max_idle_per_host > 0
    }

    fn pick(&self, remote: SocketAddrV4, version: HttpVersion) -> Option<Rc<Entry>> {
        self.prune();
        self.entries
            .borrow()
            .get(&remote)?
            .iter()
            .filter(|entry| version != HttpVersion::Http1 || entry.active.get() == 0)
            .max_by_key(|entry| entry.idle_since.get())
            .cloned()
    }

    fn insert(
        self: &Rc<Self>,
        remote: SocketAddrV4,
        connection: Connection,
        epoch: &Rc<()>,
    ) -> Rc<Entry> {
        let cached = self.enabled() && Rc::ptr_eq(epoch, &self.epoch.borrow());
        let entry = Rc::new(Entry {
            remote,
            version: connection.version(),
            connection: Mutex::new(Some(connection)),
            active: Cell::new(0),
            idle_since: Cell::new(None),
            cached: Cell::new(cached),
        });
        if cached {
            self.entries
                .borrow_mut()
                .entry(remote)
                .or_default()
                .push(entry.clone());
            self.start_reaper();
        }
        entry
    }

    fn retire(&self, entry: &Rc<Entry>) {
        {
            let mut entries = self.entries.borrow_mut();
            if let Some(origin) = entries.get_mut(&entry.remote) {
                origin.retain(|stored| !Rc::ptr_eq(stored, entry));
                if origin.is_empty() {
                    entries.remove(&entry.remote);
                }
            }
        }
        entry.retire();
    }

    fn returned(&self, entry: &Rc<Entry>) {
        if !entry.cached.get() {
            entry.retire();
            return;
        }
        entry.idle_since.set(Some(Instant::now()));
        let idle = self
            .entries
            .borrow()
            .get(&entry.remote)
            .expect("cached connection remains in its origin")
            .iter()
            .filter(|entry| entry.active.get() == 0)
            .count();
        if idle > self.config.max_idle_per_host {
            self.retire(entry);
        }
        self.prune();
    }

    fn clear(&self) {
        *self.epoch.borrow_mut() = Rc::new(());
        let entries: Vec<_> = self
            .entries
            .borrow_mut()
            .drain()
            .flat_map(|(_, entries)| entries)
            .collect();
        for entry in entries {
            entry.retire();
        }
    }

    fn prune(&self) {
        let now = Instant::now();
        let mut retired = Vec::new();
        let mut failures = Vec::new();
        {
            let mut origins = self.entries.borrow_mut();
            origins.retain(|_, entries| {
                entries.retain(|entry| {
                    if entry.active.get() != 0 {
                        return true;
                    }
                    let expired = self
                        .config
                        .idle_timeout
                        .zip(entry.idle_since.get())
                        .is_some_and(|(timeout, since)| now.duration_since(since) >= timeout);
                    let closed = if let Ok(mut slot) = entry.connection.try_lock() {
                        let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
                        match slot
                            .as_mut()
                            .map(|connection| connection.poll_ready(&mut cx))
                        {
                            Some(Poll::Ready(Err(error))) => {
                                failures.push((entry.remote, error));
                                true
                            }
                            None => true,
                            _ => false,
                        }
                    } else {
                        false
                    };
                    if expired || closed {
                        retired.push(entry.clone());
                        false
                    } else {
                        true
                    }
                });
                !entries.is_empty()
            });
        }
        for entry in retired {
            entry.retire();
        }
        for (remote, error) in failures {
            tracing::debug!(peer = %remote, %error, "discarding closed pooled HTTP connection");
        }
    }

    fn start_reaper(self: &Rc<Self>) {
        let Some(timeout) = self.config.idle_timeout else {
            return;
        };
        if timeout.is_zero() || self.reaper.borrow().is_some() {
            return;
        }
        let mut interval = tokio::time::interval(timeout);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let (stop, mut cancelled) = oneshot::channel();
        *self.reaper.borrow_mut() = Some(stop);
        let weak = Rc::downgrade(self);
        tokio::task::spawn_local(async move {
            loop {
                tokio::select! {
                    _ = &mut cancelled => break,
                    _ = interval.tick() => {
                        let Some(shared) = weak.upgrade() else { break };
                        shared.prune();
                    }
                }
            }
        });
    }

    fn begin_connect(self: &Rc<Self>, remote: SocketAddrV4) -> Connecting {
        let waiting = self.connecting.borrow().get(&remote).cloned();
        if let Some(notify) = waiting {
            return Connecting::Wait(notify);
        }
        let notify = Rc::new(Notify::new());
        self.connecting.borrow_mut().insert(remote, notify.clone());
        Connecting::Owner(ConnectGuard {
            shared: Rc::downgrade(self),
            remote,
            notify,
        })
    }
}

enum Connecting {
    Owner(ConnectGuard),
    Wait(Rc<Notify>),
}

struct ConnectGuard {
    shared: Weak<Shared>,
    remote: SocketAddrV4,
    notify: Rc<Notify>,
}

impl Drop for ConnectGuard {
    fn drop(&mut self) {
        if let Some(shared) = self.shared.upgrade() {
            shared.connecting.borrow_mut().remove(&self.remote);
        }
        self.notify.notify_waiters();
    }
}

struct Lease {
    shared: Weak<Shared>,
    entry: Rc<Entry>,
    finished: bool,
}

impl Lease {
    fn new(shared: &Rc<Shared>, entry: Rc<Entry>) -> Self {
        entry.active.set(entry.active.get() + 1);
        entry.idle_since.set(None);
        Self {
            shared: Rc::downgrade(shared),
            entry,
            finished: false,
        }
    }

    fn finish(&mut self, complete: bool) {
        if self.finished {
            return;
        }
        self.finished = true;
        release(&self.shared, &self.entry, complete);
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.finish(false);
    }
}

fn release(shared: &Weak<Shared>, entry: &Rc<Entry>, complete: bool) {
    entry.active.set(entry.active.get() - 1);
    if let Some(shared) = shared.upgrade() {
        if !complete && entry.version == HttpVersion::Http1 {
            shared.retire(entry);
        } else if entry.active.get() == 0 {
            shared.returned(entry);
        }
    } else if entry.active.get() == 0 {
        entry.retire();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::{BodyExt, Empty, Full};
    use tokio::task::{JoinHandle, LocalSet};
    use tokio_util::compat::TokioAsyncReadCompatExt;

    async fn pair(shared: &Rc<Shared>) -> (Rc<Entry>, JoinHandle<Result<(), BoxError>>) {
        let (client, server) = tokio::io::duplex(1024);
        let service = tower::service_fn(|_: Request<Incoming>| async {
            Ok::<_, io::Error>(Response::new(Full::new(Bytes::from_static(b"pooled body"))))
        });
        let server = tokio::task::spawn_local(crate::serve_connection(server.compat(), service));
        let connection = Connection::http1(client.compat()).await.unwrap();
        let epoch = shared.epoch.borrow().clone();
        (
            shared.insert("192.0.2.1:8001".parse().unwrap(), connection, &epoch),
            server,
        )
    }

    async fn response(shared: &Rc<Shared>, entry: Rc<Entry>) -> PooledBody {
        let lease = Lease::new(shared, entry.clone());
        let response = entry
            .connection
            .lock()
            .await
            .as_mut()
            .unwrap()
            .send_request(
                Request::get("/")
                    .header("Host", "local.test")
                    .body(Empty::<Bytes>::new())
                    .unwrap(),
            );
        PooledBody::new(response.await.unwrap().into_body(), lease)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn completion_limits_idle_entries_and_zero_settings_do_not_cache() {
        LocalSet::new()
            .run_until(async {
                let shared = Shared::new(PoolConfig {
                    idle_timeout: None,
                    max_idle_per_host: 1,
                });
                let (first, first_server) = pair(&shared).await;
                let (second, second_server) = pair(&shared).await;
                let first_body = response(&shared, first.clone()).await;
                let second_body = response(&shared, second.clone()).await;
                assert_eq!(
                    second_body.collect().await.unwrap().to_bytes(),
                    b"pooled body"[..]
                );
                assert!(first.cached.get());
                first_body.collect().await.unwrap();
                assert!(!first.cached.get());
                assert!(Rc::ptr_eq(
                    &shared.pick(second.remote, HttpVersion::Http1).unwrap(),
                    &second
                ));
                shared.clear();
                first_server.await.unwrap().unwrap();
                second_server.await.unwrap().unwrap();
                for config in [
                    PoolConfig {
                        idle_timeout: None,
                        max_idle_per_host: 0,
                    },
                    PoolConfig {
                        idle_timeout: Some(Duration::ZERO),
                        max_idle_per_host: usize::MAX,
                    },
                ] {
                    let shared = Shared::new(config);
                    let (entry, server) = pair(&shared).await;
                    response(&shared, entry.clone())
                        .await
                        .collect()
                        .await
                        .unwrap();
                    assert!(shared.pick(entry.remote, HttpVersion::Http1).is_none());
                    server.await.unwrap().unwrap();
                }
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn abandoning_http1_body_does_not_return_it_to_the_cache() {
        LocalSet::new()
            .run_until(async {
                let shared = Shared::new(PoolConfig {
                    idle_timeout: None,
                    ..PoolConfig::default()
                });
                let (entry, server) = pair(&shared).await;
                let body = response(&shared, entry.clone()).await;
                tokio::task::yield_now().await;
                drop(body);
                assert!(!entry.cached.get());
                assert!(shared.pick(entry.remote, HttpVersion::Http1).is_none());
                server.await.unwrap().unwrap();
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn idle_reaping_waits_for_body_completion() {
        LocalSet::new()
            .run_until(async {
                let shared = Shared::new(PoolConfig {
                    idle_timeout: Some(Duration::from_millis(20)),
                    ..PoolConfig::default()
                });
                let (entry, server) = pair(&shared).await;
                let body = response(&shared, entry.clone()).await;
                tokio::time::sleep(Duration::from_millis(60)).await;
                assert!(entry.cached.get());
                assert_eq!(body.collect().await.unwrap().to_bytes(), b"pooled body"[..]);
                tokio::time::timeout(Duration::from_secs(1), async {
                    while entry.cached.get() {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
                server.await.unwrap().unwrap();
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_connect_owner_wakes_waiters_and_releases_the_origin() {
        let shared = Shared::new(PoolConfig::default());
        let remote = "192.0.2.1:8001".parse().unwrap();
        let Connecting::Owner(owner) = shared.begin_connect(remote) else {
            panic!("first checkout must own the dial");
        };
        let Connecting::Wait(waiter) = shared.begin_connect(remote) else {
            panic!("second checkout must share the dial");
        };
        let notified = waiter.notified();
        drop(owner);
        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .unwrap();
        assert!(matches!(shared.begin_connect(remote), Connecting::Owner(_)));
    }
}
