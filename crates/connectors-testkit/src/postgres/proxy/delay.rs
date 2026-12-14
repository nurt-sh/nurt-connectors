//! A proxy's delay: each message held for a while from the moment it arrives.

use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWriteExt as _, DuplexStream};
use tokio::sync::mpsc;
use tokio::time::{self, Instant};

/// The most bytes a delayed connection reads from its socket at once, and holds in the pipe each
/// way between what is due and what has been forwarded.
pub(super) const CHUNK: usize = 1 << 16;

/// Writes what `from` reads into `to`, each chunk once `delay` has passed since it was read; ends
/// `to` once `from` ends and every chunk is written.
///
/// `from` is read as its bytes arrive, whatever is still held, so a chunk is due by when it came,
/// not by when the chunk before it went. It is the socket, or TLS over it, whose bytes are read
/// as TLS gives them.
pub(super) async fn delayed(
    mut from: impl AsyncRead + Unpin,
    mut to: DuplexStream,
    delay: Duration,
) {
    let (due, mut held) = mpsc::unbounded_channel();
    let reading = async move {
        let mut chunk = vec![0; CHUNK];
        while let Ok(read @ 1..) = from.read(&mut chunk).await {
            if due
                .send((Instant::now() + delay, chunk[..read].to_vec()))
                .is_err()
            {
                return;
            }
        }
    };
    let writing = async move {
        while let Some((at, chunk)) = held.recv().await {
            time::sleep_until(at).await;
            if to.write_all(&chunk).await.is_err() {
                return;
            }
        }
    };
    tokio::join!(reading, writing);
}
