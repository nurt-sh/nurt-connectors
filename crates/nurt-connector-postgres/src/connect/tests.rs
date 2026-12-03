use nurt_connector::ConnectorErrorKind::{Auth, Config, Data, Internal, Transient};

use super::errors::classified;

#[test]
fn the_sqlstate_map() {
    let table = [
        (None, Transient, Some("connection_lost")),
        (Some("08000"), Transient, Some("connection_lost")),
        (Some("08006"), Transient, Some("connection_lost")),
        (Some("57P01"), Transient, Some("connection_lost")),
        (Some("57P02"), Transient, Some("connection_lost")),
        (Some("57P03"), Transient, Some("connection_lost")),
        (Some("40001"), Transient, Some("serialization_failed")),
        (Some("40P01"), Transient, Some("deadlock")),
        (Some("55P03"), Transient, Some("lock_timeout")),
        (Some("53100"), Transient, Some("disk_full")),
        (Some("53300"), Transient, Some("too_many_connections")),
        (Some("57014"), Transient, Some("statement_timeout")),
        (Some("28000"), Auth, Some("login_failed")),
        (Some("28P01"), Auth, Some("login_failed")),
        (Some("42501"), Config, Some("permission_denied")),
        (Some("3D000"), Config, Some("database_missing")),
        (Some("3F000"), Config, Some("schema_missing")),
        (Some("22001"), Data, Some("value_refused")),
        (Some("22P02"), Data, Some("value_refused")),
        (Some("23505"), Data, Some("value_refused")),
        (Some("23502"), Data, Some("value_refused")),
        (Some("42P01"), Internal, None),
        (Some("40002"), Internal, None),
        (Some("57P04"), Internal, None),
        (Some("53200"), Internal, None),
        (Some("X"), Internal, None),
    ];
    for (sqlstate, kind, code) in table {
        let error = classified("running a statement", sqlstate, "the text");
        assert_eq!(error.kind(), kind, "{sqlstate:?}");
        assert_eq!(error.code(), code, "{sqlstate:?}");
    }
}

#[test]
fn a_message_starts_with_what_was_done_and_holds_the_state_and_the_text() {
    let error = classified("running a statement", Some("23505"), "duplicate key");
    assert_eq!(
        error.to_string(),
        "running a statement: 23505: duplicate key"
    );
    let error = classified("connecting", None, "connection closed");
    assert_eq!(error.to_string(), "connecting: connection closed");
}

mod stream {
    use std::{
        io,
        pin::Pin,
        task::{Context, Poll},
    };

    use tokio::io::{AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};

    use super::super::{login::Allowed, tls::Refused, watch::Watch};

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

    fn watched_into_inner(watched: super::super::watch::Watched<Counting>) -> Counting {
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

    #[test]
    fn a_refusal_says_why() {
        assert_ne!(
            Refused { untrusted: true }.to_string(),
            Refused { untrusted: false }.to_string()
        );
        assert!(!Refused { untrusted: true }.to_string().is_empty());
        assert!(!Refused { untrusted: false }.to_string().is_empty());
    }
}
