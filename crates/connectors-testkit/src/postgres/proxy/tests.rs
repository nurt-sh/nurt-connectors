use std::time::Duration;

use tokio::io::{AsyncReadExt as _, BufWriter};
use tokio::sync::watch;
use tokio::time;

use super::forward;

/// A message forwarded reaches its peer whole through a stream that holds what it is given until
/// it is flushed, as TLS holds what a full socket has not taken: the peer, waiting for it, would
/// otherwise never have it.
#[tokio::test]
async fn a_message_forwarded_reaches_its_peer_whole_through_a_stream_that_holds_it() {
    let (near, mut far) = tokio::io::duplex(1 << 16);
    let mut holding = BufWriter::new(near);
    let (_stall, mut stalled) = watch::channel(false);
    let ready = *b"Z\0\0\0\x05I";
    forward(&mut holding, &ready, &mut stalled)
        .await
        .expect("forwarded");
    let mut read = [0; 6];
    time::timeout(Duration::from_secs(5), far.read_exact(&mut read))
        .await
        .expect("the message reached its peer")
        .expect("read whole");
    assert_eq!(read, ready);
}
