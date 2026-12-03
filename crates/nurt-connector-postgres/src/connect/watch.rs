//! The stream the protocol runs over, which watches the server's login go by.

use std::{
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_postgres::tls::{ChannelBinding, TlsStream};

use super::login::{Allowed, Follower, Progress, Stop};

/// What one dial's stream saw of the login, shared with the dial, which reads it where the
/// connection failed to say why.
#[derive(Clone, Debug)]
pub(super) struct Watch {
    allowed: Allowed,
    stopped: Arc<Mutex<Option<Stop>>>,
}

impl Watch {
    pub(super) fn new(allowed: Allowed) -> Self {
        Self {
            allowed,
            stopped: Arc::new(Mutex::new(None)),
        }
    }

    /// Why the stream ended the connection, where it did.
    pub(super) fn stopped(&self) -> Option<Stop> {
        *self.stopped.lock()
    }

    /// `stream` as the stream the protocol runs over.
    pub(super) fn over<S>(&self, stream: S) -> Watched<S> {
        Watched {
            stream,
            watch: self.clone(),
            follower: Follower::default(),
            progress: Progress::Following,
        }
    }
}

/// A stream that passes every byte on unchanged, and ends the connection with an error, before
/// the driver reads them, where the server's first request of a login asks for a way the
/// configuration does not allow. Once the login is done it only passes bytes on.
#[derive(Debug)]
pub(super) struct Watched<S> {
    stream: S,
    watch: Watch,
    follower: Follower,
    progress: Progress,
}

impl<S: AsyncRead + Unpin> AsyncRead for Watched<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = &mut *self;
        let before = buffer.filled().len();
        let read = Pin::new(&mut this.stream).poll_read(context, buffer);
        if matches!(read, Poll::Ready(Ok(()))) && this.progress == Progress::Following {
            match this
                .follower
                .follow(&buffer.filled()[before..], this.watch.allowed)
            {
                Ok(progress) => this.progress = progress,
                Err(stop) => {
                    *this.watch.stopped.lock() = Some(stop);
                    // Nothing of what was read reaches the driver.
                    buffer.set_filled(before);
                    return Poll::Ready(Err(io::Error::other("the login was ended")));
                }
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

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffers: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write_vectored(context, buffers)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }
}

impl<S: TlsStream + Unpin> TlsStream for Watched<S> {
    fn channel_binding(&self) -> ChannelBinding {
        self.stream.channel_binding()
    }
}
