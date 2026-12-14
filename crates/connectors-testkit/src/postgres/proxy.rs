//! A TCP proxy in front of a [`Database`], which cuts its connections, holds their bytes back or
//! delays them where a test says, and counts what their clients ask.
//!
//! It reads the protocol's messages in the clear. A proxy [`before`](Proxy::before) a database
//! declines a client's request for TLS, as a server that offers none does: the client goes on in
//! the clear, or gives up. One [`terminating`](Proxy::terminating) TLS grants it with a
//! certificate of its own CA's and speaks TLS to the server, and reads the same messages between.
//! Either declines a request for GSS encryption. It is a test fixture, not a way a connector
//! reaches a server.

mod cut;
mod delay;
mod hold;
mod link;
#[cfg(test)]
mod tests;
mod tls;
mod trips;

use std::future;
use std::io::{self, Cursor};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time;

use self::cut::prepared;
pub use self::cut::{Armed, Cut};
use self::delay::delayed;
pub use self::hold::Held;
use self::hold::Hold;
use self::link::{Asks, Link};
use self::tls::{Stream, Terminating, Upstream, dialed, negotiated};
pub use self::trips::Counts;
use self::trips::Tally;
use super::Database;

/// The address the proxy listens on.
const LOOPBACK: &str = "127.0.0.1";

/// How long the proxy waits after it failed to accept a connection, before it tries again.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(50);

/// A TCP proxy in front of a [`Database`], which a test tells when to cut its connections.
#[derive(Debug)]
pub struct Proxy {
    database: Database,
    shared: Arc<Shared>,
    accepting: JoinHandle<()>,
}

/// What the proxy and each connection it forwards share.
#[derive(Debug)]
struct Shared {
    /// The cut the next simple query or Parse it matches takes, on whichever connection sends it,
    /// and what it tells once it fires.
    armed: Mutex<Option<(Cut, Arc<AtomicBool>)>>,
    /// The hold the next `COPY` a server begins takes, on whichever connection it begins.
    copy: Mutex<Option<Arc<Hold>>>,
    /// The hold the next `COPY ... TO STDOUT` a server sends takes once it has sent as many bytes
    /// of its data as this says, on whichever connection it sends them.
    copy_out: Mutex<Option<(usize, Arc<Hold>)>>,
    /// The hold the next Parse a client sends takes, on whichever connection sends it.
    parse: Mutex<Option<Arc<Hold>>>,
    /// How many times every open connection was cut.
    cuts: watch::Sender<u64>,
    stalled: watch::Sender<bool>,
    /// How long each message is held, each way, on a connection made from now on.
    delay: Mutex<Duration>,
    /// The server a connection made from now on is forwarded to.
    upstream: Mutex<Upstream>,
    /// What the proxy serves a client's TLS with, where it ends TLS itself.
    terminating: Option<Terminating>,
    /// What every connection asked.
    tally: Tally,
}

impl Shared {
    /// The armed cut, taken, where `text`, of a simple query or of the statement a Parse prepares
    /// as the message of type `kind` says, starts with its SQL: a Parse takes a cut before it
    /// alone, as its answer comes in parts the cuts after a query do not count.
    fn take(&self, kind: u8, text: &[u8]) -> Option<(Cut, Arc<AtomicBool>)> {
        self.armed.lock().take_if(|(cut, _)| {
            let taken = kind == b'Q' || matches!(cut, Cut::Before(_));
            taken && text.starts_with(cut.sql().as_bytes())
        })
    }

    /// The armed hold of a `COPY`'s data, taken.
    fn take_hold(&self) -> Option<Arc<Hold>> {
        self.copy.lock().take()
    }

    /// The armed hold of a `COPY ... TO STDOUT`'s data, taken, where the server has sent `sent`
    /// bytes of that data, as many as the hold lets through or more.
    fn take_copy_out(&self, sent: usize) -> Option<Arc<Hold>> {
        self.copy_out
            .lock()
            .take_if(|(after, _)| sent >= *after)
            .map(|(_, hold)| hold)
    }

    /// The armed hold of the answers from a Parse on, taken.
    fn take_answers(&self) -> Option<Arc<Hold>> {
        self.parse.lock().take()
    }
}

impl Proxy {
    /// A proxy that forwards each connection made to it to `database`, until it is dropped, in
    /// the clear: it declines a client's request for TLS.
    ///
    /// # Panics
    ///
    /// Where it cannot listen on a port of the loopback address.
    pub async fn before(database: &Database) -> Self {
        Self::listening(database, None).await
    }

    /// A proxy that forwards each connection made to it to `database`, until it is dropped, and
    /// ends TLS itself: it grants a client's request for TLS with a certificate for `localhost`
    /// and `127.0.0.1` that a CA of its own signed, and speaks TLS to the server, which it checks
    /// against `database`'s CA, whatever the client asked.
    ///
    /// Every arm of the proxy's falls on the messages between as it falls on a proxy's
    /// [before](Self::before) a database. What [`database`](Self::database) gives names the
    /// proxy's CA. The proxy is a man in the
    /// middle by construction, which channel binding exists to refuse: a login a client binds to
    /// the proxy's certificate the server, holding its own, refuses, whether the client prefers
    /// binding or requires it, so a client through the proxy logs in with binding disabled. A
    /// client that asks for no TLS goes on in the clear to the proxy.
    ///
    /// # Panics
    ///
    /// Where it cannot listen on a port of the loopback address, or its CA and certificate cannot
    /// be made.
    pub async fn terminating(database: &Database) -> Self {
        let terminating = Terminating::new();
        let ca = terminating.ca();
        let mut proxy = Self::listening(database, Some(terminating)).await;
        proxy.database.ca = ca;
        proxy
    }

    /// A proxy before `database`, ending TLS itself where `terminating` says what it serves a
    /// client's TLS with.
    async fn listening(database: &Database, terminating: Option<Terminating>) -> Self {
        let listener = TcpListener::bind((LOOPBACK, 0))
            .await
            .expect("the proxy listens on the loopback address");
        let port = listener
            .local_addr()
            .expect("a listener has an address")
            .port();
        let shared = Arc::new(Shared {
            armed: Mutex::new(None),
            copy: Mutex::new(None),
            copy_out: Mutex::new(None),
            parse: Mutex::new(None),
            cuts: watch::Sender::new(0),
            stalled: watch::Sender::new(false),
            delay: Mutex::new(Duration::ZERO),
            upstream: Mutex::new(upstream(database)),
            terminating,
            tally: Tally::default(),
        });
        let accepting = tokio::spawn(accept(listener, Arc::clone(&shared)));
        Self {
            database: Database {
                host: LOOPBACK.to_owned(),
                port,
                ..database.clone()
            },
            shared,
            accepting,
        }
    }

    /// The database as reached through the proxy.
    pub fn database(&self) -> Database {
        self.database.clone()
    }

    /// Cuts every connection open now; one made later is forwarded.
    pub fn cut_now(&self) {
        self.shared.cuts.send_modify(|cuts| *cuts += 1);
    }

    /// Holds every message back while `stalled`, from a connection's startup message on: a
    /// request for encryption, and a TLS handshake, before it are answered.
    ///
    /// A stall can fall between the messages a client sent at once, and leave the server
    /// waiting between them: a statement's timeout can pass there, where the client's driver
    /// does not look for it. [`hold_copy`](Self::hold_copy) holds a statement in flight alone.
    pub fn stall(&self, stalled: bool) {
        self.shared.stalled.send_replace(stalled);
    }

    /// Holds each message of a connection made from now on for `delay`, each way, from the moment
    /// it arrives: messages that arrive together, as statements sent at once do, are held
    /// together, so a round trip takes twice `delay` more, however many messages it carries.
    ///
    /// The runtime's timer has a millisecond's granularity: a hold ends no sooner than the end of
    /// the millisecond its delay falls in, so it lasts longer than `delay`. A zero `delay` holds
    /// nothing and sets no timer: a connection goes on as through an undelayed proxy. Cuts, holds
    /// and stalls fall on messages as the delay lets them go. A request for encryption, and a
    /// TLS handshake, which come before the messages, are answered as they come, the startup
    /// message held from then on.
    pub fn delay(&self, delay: Duration) {
        *self.shared.delay.lock() = delay;
    }

    /// What the clients of every connection made through the proxy asked, so far.
    pub fn counts(&self) -> Counts {
        self.shared.tally.counts()
    }

    /// Forwards each connection made from now on to `database`'s server, as an address that
    /// moves with a failover moves to the promoted standby; a connection open now goes on to the
    /// server it reaches.
    ///
    /// `database` is the same database on that server, as
    /// [`StandbyPair::on_standby`](super::StandbyPair::on_standby) gives it, so what
    /// [`database`](Self::database) gives goes on naming it.
    pub fn point_at(&self, database: &Database) {
        *self.shared.upstream.lock() = upstream(database);
    }
}

/// The server `database` names, as a proxy forwards to it.
fn upstream(database: &Database) -> Upstream {
    Upstream {
        host: database.host.clone(),
        port: database.port,
        ca: database.ca.clone(),
    }
}

impl Drop for Proxy {
    /// Ends the proxy's connections with it.
    fn drop(&mut self) {
        self.accepting.abort();
    }
}

/// Forwards each connection `listener` accepts to the server the proxy points at as it accepts
/// it, in a task the set ends with it.
async fn accept(listener: TcpListener, shared: Arc<Shared>) {
    let mut connections = JoinSet::new();
    loop {
        let Ok((client, _)) = listener.accept().await else {
            // An error that lasts, as one of no file descriptors left, is waited out, not spun on.
            time::sleep(ACCEPT_BACKOFF).await;
            continue;
        };
        let cuts = shared.cuts.subscribe();
        let upstream = shared.upstream.lock().clone();
        connections.spawn(serve(client, upstream, Arc::clone(&shared), cuts));
        while connections.try_join_next().is_some() {}
    }
}

/// Forwards `client` to a connection of its own to `upstream`, until either ends or the proxy
/// cuts it.
async fn serve(
    client: TcpStream,
    upstream: Upstream,
    shared: Arc<Shared>,
    mut cuts: watch::Receiver<u64>,
) {
    let Ok(server) = TcpStream::connect((upstream.host.as_str(), upstream.port)).await else {
        return;
    };
    for stream in [&client, &server] {
        stream.set_nodelay(true).ok();
    }
    tokio::select! {
        biased;
        _ = cuts.changed() => {}
        _ = connected(client, server, &upstream, &shared) => {}
    }
}

/// Begins the connection each way, the client's requests for encryption answered and the
/// server's TLS made where the proxy ends TLS, then forwards its messages both ways, the
/// client's startup message first, until one direction ends.
async fn connected(
    client: TcpStream,
    server: TcpStream,
    upstream: &Upstream,
    shared: &Shared,
) -> io::Result<()> {
    let terminating = shared.terminating.as_ref();
    let (client, startup) = negotiated(client, terminating).await?;
    let server = dialed(server, upstream, terminating).await?;
    forward_both(client, server, startup, shared).await
}

/// Forwards the client's startup message, `startup`, read already, then each message both ways,
/// until one direction ends; each message once the proxy's delay has passed since it arrived,
/// where it has one.
///
/// Each stream is the socket itself or TLS over it, which the messages pass alike.
async fn forward_both(
    client: Stream,
    server: Stream,
    startup: Vec<u8>,
    shared: &Shared,
) -> io::Result<()> {
    let (client_read, client_write) = tokio::io::split(client);
    let (server_read, server_write) = tokio::io::split(server);
    // The startup message comes first, as from the client; the server's direction starts bare.
    let client_read = Cursor::new(startup).chain(client_read);
    let server_read = Cursor::new(Vec::new()).chain(server_read);
    let writes = [client_write, server_write];
    let delay = *shared.delay.lock();
    if delay.is_zero() {
        return forward_messages([client_read, server_read], writes, shared).await;
    }
    let (client_due, client_pipe) = tokio::io::duplex(delay::CHUNK);
    let (server_due, server_pipe) = tokio::io::duplex(delay::CHUNK);
    // Each direction ends its pipe once its socket ends and what it read is forwarded, which ends
    // the messages, so the delays never end the connection themselves.
    let delaying = async {
        tokio::join!(
            delayed(client_read, client_pipe, delay),
            delayed(server_read, server_pipe, delay),
        );
        future::pending::<()>().await;
    };
    tokio::select! {
        biased;
        ended = forward_messages([client_due, server_due], writes, shared) => ended,
        () = delaying => Ok(()),
    }
}

/// Forwards the client's startup message, read from `client_read`, then each message both ways,
/// until one direction ends.
async fn forward_messages<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    [client_read, server_read]: [R; 2],
    [client_write, mut server_write]: [W; 2],
    shared: &Shared,
) -> io::Result<()> {
    let mut client_read = BufReader::new(client_read);
    let mut stalled = shared.stalled.subscribe();
    startup(&mut client_read, &mut server_write, &mut stalled).await?;
    let link = Link::default();
    let server_read = BufReader::new(server_read);
    tokio::select! {
        biased;
        ended = frontend(client_read, server_write, (shared, &link), stalled.clone()) => ended,
        ended = backend(server_read, client_write, (shared, &link), stalled) => ended,
    }
}

/// Forwards the client's startup message, which has no type byte, to the server.
async fn startup(
    from: &mut (impl AsyncRead + Unpin),
    server: &mut (impl AsyncWrite + Unpin),
    stalled: &mut watch::Receiver<bool>,
) -> io::Result<()> {
    let mut length = [0; 4];
    from.read_exact(&mut length).await?;
    let mut message = length.to_vec();
    message.resize(length_of(length, 8)?, 0);
    from.read_exact(&mut message[4..]).await?;
    forward(server, &message, stalled).await
}

/// Forwards the client's messages to the server, but where a query or a Parse takes a cut that
/// falls before it, and from the first data of a `COPY` that takes a hold until it is released; a
/// Parse that takes a hold of the answers goes on, and hands the hold to the other direction.
async fn frontend(
    mut from: impl AsyncRead + Unpin,
    mut to: impl AsyncWrite + Unpin,
    (shared, link): (&Shared, &Link),
    mut stalled: watch::Receiver<bool>,
) -> io::Result<()> {
    let mut message = Vec::new();
    let mut asks = Asks {
        asked: 1,
        synced: None,
        copies: 0,
    };
    loop {
        read_message(&mut from, &mut message).await?;
        link.trip.lock().sent(message[0], &shared.tally);
        let copies = asks.copies;
        asks.count(message[0], link);
        // The first data, end or failure of a copy the server began: it waits inside the `COPY`.
        let hold = if asks.copies > copies {
            shared.take_hold()
        } else {
            None
        };
        if let Some(hold) = hold {
            hold.take();
            hold.released().await;
        }
        // The other direction learns of a hold of its answers before the server can answer.
        if message[0] == b'P'
            && let Some(hold) = shared.take_answers()
        {
            hold.take();
            *link.answers.lock() = Some(hold);
        }
        let asked = asks.asked;
        let cut = match message[0] {
            b'Q' => shared.take(b'Q', &message[5..]),
            b'P' => prepared(&message[5..]).and_then(|text| shared.take(b'P', text)),
            _ => None,
        };
        // The other direction learns where a cut falls before the server can answer.
        match cut {
            Some((Cut::Before(_), fired)) => {
                fired.store(true, Ordering::SeqCst);
                return Ok(());
            }
            Some((Cut::AfterSent(_), fired)) => {
                *link.fired.lock() = Some(fired);
                link.held.store(asked, Ordering::SeqCst);
            }
            Some((Cut::AfterAnswered(_), fired)) => {
                *link.fired.lock() = Some(fired);
                link.last.store(asked, Ordering::SeqCst);
            }
            None => {}
        }
        forward(&mut to, &message, &mut stalled).await?;
    }
}

/// Forwards the server's messages to the client, but those of the answer a cut holds back, those
/// from a hold of the answers on until it is released, and those of a `COPY ... TO STDOUT` from
/// where a hold of its data falls until it is released; ends once the answer a cut falls after has
/// come.
async fn backend(
    mut from: impl AsyncRead + Unpin,
    mut to: impl AsyncWrite + Unpin,
    (shared, link): (&Shared, &Link),
    mut stalled: watch::Receiver<bool>,
) -> io::Result<()> {
    let (mut message, mut answered) = (Vec::new(), 0);
    // The bytes of the data of the `COPY ... TO STDOUT` the server is sending, sent so far: none
    // outside one.
    let mut copied: Option<usize> = None;
    loop {
        read_message(&mut from, &mut message).await?;
        // Counted before the client can see it, and so before the client sends the copy's data.
        if message[0] == b'G' {
            link.copies.fetch_add(1, Ordering::SeqCst);
        }
        match message[0] {
            b'H' => copied = Some(0),
            b'd' => {
                if let Some(sent) = copied.as_mut() {
                    if let Some(hold) = shared.take_copy_out(*sent) {
                        hold.take();
                        hold.released().await;
                    }
                    *sent = sent.saturating_add(message.len());
                }
            }
            b'c' | b'E' => copied = None,
            _ => {}
        }
        let answers = link.answers.lock().take();
        if let Some(hold) = answers {
            hold.released().await;
        }
        let held = link.held.load(Ordering::SeqCst) == answered + 1;
        if !held {
            forward(&mut to, &message, &mut stalled).await?;
            // Once returned: the client may send its next statement from here on.
            if matches!(message[0], b'Z' | b'G') {
                link.trip.lock().answered();
            }
        }
        if message[0] == b'Z' {
            answered += 1;
            if held || link.last.load(Ordering::SeqCst) == answered {
                link.fire();
                return Ok(());
            }
        }
    }
}

/// Reads one message, its type byte and its length included, into `message`.
async fn read_message(
    from: &mut (impl AsyncRead + Unpin),
    message: &mut Vec<u8>,
) -> io::Result<()> {
    message.resize(5, 0);
    from.read_exact(message).await?;
    let length = length_of([message[1], message[2], message[3], message[4]], 4)?;
    message.resize(1 + length, 0);
    from.read_exact(&mut message[5..]).await?;
    Ok(())
}

/// The length a message's length field holds, which counts the field; an error where it is less
/// than `least`.
fn length_of(field: [u8; 4], least: usize) -> io::Result<usize> {
    usize::try_from(u32::from_be_bytes(field))
        .ok()
        .filter(|length| *length >= least)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "a message's length is wrong"))
}

/// Writes `bytes` to `to`, once the proxy is not stalled, and flushes them.
///
/// TLS takes what it is given before it has sent all of it, where the socket is full, and holds
/// the rest until the next write or flush: a message the peer waits for, with no other behind it,
/// would never come whole.
async fn forward(
    to: &mut (impl AsyncWrite + Unpin),
    bytes: &[u8],
    stalled: &mut watch::Receiver<bool>,
) -> io::Result<()> {
    stalled
        .wait_for(|stalled| !*stalled)
        .await
        .map(drop)
        .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))?;
    to.write_all(bytes).await?;
    to.flush().await
}
