//! Tokio adapter for worker-local AF_XDP polling.

use super::{FdNotifier, ReactorHandle, Runtime};
use ::tokio::{
    io::{Interest, unix::AsyncFd},
    sync::watch,
    time::{Sleep, sleep_until},
};
use anyhow::{Result, anyhow};
use std::{
    io,
    os::fd::{BorrowedFd, OwnedFd},
    task::{Context, Poll, ready},
    time::Instant,
};

/// Use inside a Tokio runtime with I/O and time enabled for waiting modes.
#[derive(Clone, Copy, Default, Debug)]
pub struct TokioRuntime;

/// A worker-local registration owning a duplicate of the AF_XDP descriptor.
pub struct TokioFdNotifier(AsyncFd<OwnedFd>);

impl Runtime for TokioRuntime {
    type Notifier = TokioFdNotifier;
    type Timer = Sleep;

    fn now(&self) -> Instant {
        ::tokio::time::Instant::now().into_std()
    }

    fn register(&self, fd: BorrowedFd<'_>) -> io::Result<Self::Notifier> {
        let owned = fd.try_clone_to_owned()?;
        // SAFETY: AsyncFd takes exclusive ownership of a stable OwnedFd.
        let rx = unsafe { AsyncFd::register_with_interest(owned, Interest::READABLE) }?;
        Ok(TokioFdNotifier(rx))
    }

    fn sleep_until(&self, deadline: Instant) -> Sleep {
        sleep_until(deadline.into())
    }
}

impl FdNotifier for TokioFdNotifier {
    fn poll_readable(
        &mut self,
        cx: &mut Context<'_>,
        check: impl FnOnce() -> Result<bool>,
    ) -> Poll<Result<bool>> {
        let mut guard = ready!(self.0.poll_read_ready(cx))?;
        if guard.ready().is_error() || guard.ready().is_read_closed() {
            return Poll::Ready(Err(anyhow!("AF_XDP RX descriptor failed or closed")));
        }
        let received = check()?;
        if !received {
            guard.clear_ready();
        }
        Poll::Ready(Ok(received))
    }
}

// Bridge relays can have multiple simultaneous failure waiters. Unlike the
// queue's single-consumer wake, this notification must reach all of them.
pub(super) struct FailureSignal(watch::Sender<Option<String>>);

impl Default for FailureSignal {
    fn default() -> Self {
        Self(watch::channel(None).0)
    }
}

impl FailureSignal {
    pub(super) fn fail(&self, message: &str) {
        self.0.send_replace(Some(message.to_owned()));
    }
}

impl ReactorHandle {
    pub(crate) async fn failed(&self) -> io::Error {
        let mut receiver = self.shared.borrow().failure_signal.0.subscribe();
        let message = receiver
            .wait_for(|message| message.is_some())
            .await
            .expect("reactor handle retains a failure sender")
            .as_ref()
            .expect("failure is set")
            .clone();
        io::Error::new(io::ErrorKind::BrokenPipe, message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::poll_fn,
        io::{Read, Write},
        os::{fd::AsFd, unix::net::UnixStream},
        time::Duration,
    };

    #[::tokio::test]
    async fn failed_check_preserves_the_edge_and_empty_check_rearms() -> Result<()> {
        let (mut reader, mut writer) = UnixStream::pair()?;
        reader.set_nonblocking(true)?;
        let mut rx = TokioRuntime.register(reader.as_fd())?;
        ::tokio::time::timeout(Duration::from_secs(1), async {
            for byte in [1, 2] {
                writer.write_all(&[byte])?;
                let error = poll_fn(|cx| rx.poll_readable(cx, || anyhow::bail!("failed check")))
                    .await
                    .unwrap_err();
                assert_eq!(error.to_string(), "failed check");
                let mut buffer = [0];
                poll_fn(|cx| {
                    rx.poll_readable(cx, || {
                        reader.read_exact(&mut buffer)?;
                        Ok(true)
                    })
                })
                .await?;
                assert_eq!(buffer, [byte]);
                poll_fn(|cx| {
                    rx.poll_readable(cx, || {
                        assert_eq!(
                            reader.read(&mut buffer).unwrap_err().kind(),
                            io::ErrorKind::WouldBlock
                        );
                        Ok(false)
                    })
                })
                .await?;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }
}
