use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};

use super::super::login::Allowed;
use super::Watch;

/// A sink that counts what is flushed and shut down.
#[derive(Default)]
struct Counting {
    flushes: u32,
    shutdowns: u32,
    written: Vec<u8>,
}

impl AsyncWrite for Counting {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.written.extend(bytes);
        Poll::Ready(Ok(bytes.len()))
    }

    fn poll_flush(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.flushes += 1;
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.shutdowns += 1;
        Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn the_stream_passes_writes_flushes_and_shutdowns_on() {
    let mut watched = Watch::new(Allowed::default()).over(Counting::default());
    watched.write_all(b"startup").await.expect("a write");
    watched.flush().await.expect("a flush");
    watched.shutdown().await.expect("a shutdown");
    let Counting {
        flushes,
        shutdowns,
        written,
    } = &watched_into_inner(watched);
    assert_eq!(written, b"startup");
    assert_eq!((*flushes, *shutdowns), (1, 1));
}

fn watched_into_inner(watched: super::Watched<Counting>) -> Counting {
    watched.into_inner()
}

#[tokio::test]
async fn the_stream_passes_reads_on_unchanged_and_ends_a_refused_login() {
    let ok = [b'R', 0, 0, 0, 8, 0, 0, 0, 0, b'Z', 0, 0, 0, 5, b'I'];
    let (mut server, client) = tokio::io::duplex(64);
    let watch = Watch::new(Allowed::default());
    let mut watched = watch.over(client);
    server.write_all(&ok).await.expect("a write");
    let mut read = [0_u8; 15];
    watched.read_exact(&mut read).await.expect("a read");
    assert_eq!(read, ok);
    assert_eq!(watch.stopped(), None);

    // The login is over: what follows is not followed.
    server
        .write_all(&[b'R', 0, 0, 0, 12, 0, 0, 0, 5])
        .await
        .expect("a write");
    let mut read = [0_u8; 9];
    watched.read_exact(&mut read).await.expect("a read");

    let (mut server, client) = tokio::io::duplex(64);
    let watch = Watch::new(Allowed::default());
    let mut watched = watch.over(client);
    server
        .write_all(&[b'R', 0, 0, 0, 12, 0, 0, 0, 5, 1, 2, 3, 4])
        .await
        .expect("a write");
    let mut read = [0_u8; 13];
    let error = watched
        .read_exact(&mut read)
        .await
        .expect_err("a refused login");
    assert_eq!(error.kind(), io::ErrorKind::Other);
    assert!(watch.stopped().is_some());
}

#[tokio::test]
async fn a_login_that_was_ended_is_not_read_on_from() {
    let (mut server, client) = tokio::io::duplex(64);
    let watch = Watch::new(Allowed::default());
    let mut watched = watch.over(client);
    // An MD5 request, which nothing allows.
    server
        .write_all(&[b'R', 0, 0, 0, 12, 0, 0, 0, 5, 1, 2, 3, 4])
        .await
        .expect("a write");
    let mut read = [0_u8; 13];
    watched
        .read_exact(&mut read)
        .await
        .expect_err("a refused login");
    server.write_all(b"after").await.expect("a write");
    let error = watched
        .read(&mut [0_u8; 5])
        .await
        .expect_err("an ended login");
    assert_eq!(error.kind(), io::ErrorKind::Other);
    assert_eq!(error.to_string(), "the login was ended");
    // What the server sent after the refusal is still there, unread.
    let mut client = watched.into_inner();
    let mut after = [0_u8; 5];
    client.read_exact(&mut after).await.expect("a read");
    assert_eq!(&after, b"after");
}
