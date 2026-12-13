//! The stream the protocol runs over, which watches the server's login go by.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_postgres::tls::{ChannelBinding, TlsStream};

use super::login::{Allowed, Follower, Stop};

#[cfg(test)]
mod tests;

/// What one dial's stream saw of the login, shared with the dial, which reads it where the
/// connection failed to say why.
#[derive(Clone, Debug)]
pub(super) struct Watch {
    allowed: Allowed,
    seen: Arc<Mutex<Seen>>,
}

/// What the stream has seen of the login.
#[derive(Clone, Copy, Debug, Default)]
struct Seen {
    stopped: Option<Stop>,
    asked_for_password: bool,
}

impl Watch {
    pub(super) fn new(allowed: Allowed) -> Self {
        Self {
            allowed,
            seen: Arc::new(Mutex::new(Seen::default())),
        }
    }

    /// Why the stream ended the connection, where it did.
    pub(super) fn stopped(&self) -> Option<Stop> {
        self.seen.lock().stopped
    }

    /// Whether the server asked for a password, in any way.
    pub(super) fn asked_for_password(&self) -> bool {
        self.seen.lock().asked_for_password
    }

    /// `stream` as the stream the protocol runs over.
    pub(super) fn over<S>(&self, stream: S) -> Watched<S> {
        Watched {
            stream,
            watch: self.clone(),
            follower: Follower::default(),
        }
    }
}

/// A stream that passes every byte on unchanged, and ends the connection with an error, before
/// the driver reads them, where the server's first request of a login asks for a way the
/// configuration does not allow.
///
/// Once the login is done it only passes bytes on.
#[derive(Debug)]
pub(super) struct Watched<S> {
    stream: S,
    watch: Watch,
    follower: Follower,
}

#[cfg(test)]
impl<S> Watched<S> {
    /// The stream underneath, for a test to look at.
    pub(super) fn into_inner(self) -> S {
        self.stream
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Watched<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = &mut *self;
        if this.watch.stopped().is_some() {
            // A login that ended is not read on from.
            return Poll::Ready(Err(io::Error::other("the login was ended")));
        }
        let before = buffer.filled().len();
        let read = Pin::new(&mut this.stream).poll_read(context, buffer);
        if matches!(read, Poll::Ready(Ok(()))) {
            let followed = this
                .follower
                .follow(&buffer.filled()[before..], this.watch.allowed);
            let mut seen = this.watch.seen.lock();
            seen.asked_for_password = this.follower.asked_for_password();
            if let Err(stop) = followed {
                seen.stopped = Some(stop);
                // Nothing of what was read reaches the driver.
                buffer.set_filled(before);
                return Poll::Ready(Err(io::Error::other("the login was ended")));
            }
        }
        read
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Watched<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(context, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(context)
    }
}

impl<S: TlsStream + Unpin> TlsStream for Watched<S> {
    fn channel_binding(&self) -> ChannelBinding {
        self.stream.channel_binding()
    }
}
