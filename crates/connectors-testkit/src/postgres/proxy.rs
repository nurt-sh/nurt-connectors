//! A TCP proxy in front of a [`Database`], which cuts its connections, holds their bytes back or
//! delays them where a test says, and counts what their clients ask.
//!
//! It reads the protocol's messages in the clear, so it declines a client's request for TLS or
//! for GSS encryption, as a server that offers neither does: the client goes on in the clear, or
//! gives up. It is a test fixture, not a way a connector reaches a server.

mod delay;
mod trips;

use std::future;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time;

use self::delay::delayed;
pub use self::trips::Counts;
use self::trips::{Tally, Trip};
use super::Database;

/// The address the proxy listens on.
const LOOPBACK: &str = "127.0.0.1";

/// How long the proxy waits after it failed to accept a connection, before it tries again.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(50);

/// The codes a client sends in place of its startup message to ask for TLS, and for GSS
/// encryption.
const ENCRYPTION_REQUESTS: [u32; 2] = [80_877_103, 80_877_104];

/// A TCP proxy in front of a [`Database`], which a test tells when to cut its connections.
#[derive(Debug)]
pub struct Proxy {
    database: Database,
    shared: Arc<Shared>,
    accepting: JoinHandle<()>,
}

/// When a proxy cuts a connection, by the simple query whose text starts with the SQL given.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cut {
    /// Before the query is forwarded to the server.
    Before(&'static str),
    /// Once the query is forwarded, before any of its answer is returned.
    ///
    /// The proxy holds the answer back until the server has sent all of it, so the query ran.
    AfterSent(&'static str),
    /// Once its whole answer is returned.
    AfterAnswered(&'static str),
}

/// A cut [`Proxy::cut_when`] armed, which tells whether it has cut its connection.
///
/// A cut armed again in its place before any connection took it never fires.
#[derive(Clone, Debug)]
pub struct Armed(Arc<AtomicBool>);

impl Armed {
    /// Whether a connection sent the query the cut names and the proxy cut it there, as the cut
    /// says: before the query, or once its answer was held back or returned.
    pub fn fired(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

impl Cut {
    const fn sql(self) -> &'static str {
        match self {
            Self::Before(sql) | Self::AfterSent(sql) | Self::AfterAnswered(sql) => sql,
        }
    }
}

/// A hold of a `COPY`'s data, armed by [`Proxy::hold_copy`]: it tells whether it holds a
/// connection's data back, and lets the data go on.
///
/// A hold armed again in its place before any connection took it holds nothing.
#[derive(Clone, Debug)]
pub struct Held(Arc<Hold>);

impl Held {
    /// Whether a connection's `COPY` data is held back, or was until the hold was released: its
    /// server began the `COPY` and waits inside it for the data.
    pub fn held(&self) -> bool {
        self.0.taken.load(Ordering::SeqCst)
    }

    /// Lets the held data, and what its client sent after it, go on to the server.
    pub fn release(&self) {
        self.0.released.send_replace(true);
    }
}

/// What a hold of a `COPY`'s data and the connection that takes it share.
#[derive(Debug)]
struct Hold {
    /// Whether a connection took the hold.
    taken: AtomicBool,
    /// Whether the hold was released.
    released: watch::Sender<bool>,
}

impl Hold {
    /// Waits until the hold is released.
    async fn released(&self) {
        // The sender lives as long as `self`, so the wait ends only once it is released.
        self.released
            .subscribe()
            .wait_for(|released| *released)
            .await
            .ok();
    }
}

/// What the proxy and each connection it forwards share.
#[derive(Debug)]
struct Shared {
    /// The cut the next simple query it matches takes, on whichever connection sends it, and
    /// what it tells once it fires.
    armed: Mutex<Option<(Cut, Arc<AtomicBool>)>>,
    /// The hold the next `COPY` a server begins takes, on whichever connection it begins.
    copy: Mutex<Option<Arc<Hold>>>,
    /// How many times every open connection was cut.
    cuts: watch::Sender<u64>,
    stalled: watch::Sender<bool>,
    /// How long each message is held, each way, on a connection made from now on.
    delay: Mutex<Duration>,
    /// What every connection asked.
    tally: Tally,
}

impl Shared {
    /// The armed cut, taken, where the text of a simple query, `text`, starts with its SQL.
    fn take(&self, text: &[u8]) -> Option<(Cut, Arc<AtomicBool>)> {
        self.armed
            .lock()
            .take_if(|(cut, _)| text.starts_with(cut.sql().as_bytes()))
    }

    /// The armed hold of a `COPY`'s data, taken.
    fn take_hold(&self) -> Option<Arc<Hold>> {
        self.copy.lock().take()
    }
}

impl Proxy {
    /// A proxy that forwards each connection made to it to `database`, until it is dropped.
    ///
    /// # Panics
    ///
    /// Where it cannot listen on a port of the loopback address.
    pub async fn before(database: &Database) -> Self {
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
            cuts: watch::Sender::new(0),
            stalled: watch::Sender::new(false),
            delay: Mutex::new(Duration::ZERO),
            tally: Tally::default(),
        });
        let upstream = (database.host.clone(), database.port);
        let accepting = tokio::spawn(accept(listener, upstream, Arc::clone(&shared)));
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

    /// Cuts the connection that next sends a simple query `when` matches, as `when` says, once;
    /// what it returns tells whether it did.
    pub fn cut_when(&self, when: Cut) -> Armed {
        let fired = Arc::new(AtomicBool::new(false));
        *self.shared.armed.lock() = Some((when, Arc::clone(&fired)));
        Armed(fired)
    }

    /// Holds every byte back while `stalled`.
    ///
    /// A stall can fall between the messages a client sent at once, and leave the server
    /// waiting between them: a statement's timeout can pass there, where the client's driver
    /// does not look for it. [`hold_copy`](Self::hold_copy) holds a statement in flight alone.
    pub fn stall(&self, stalled: bool) {
        self.shared.stalled.send_replace(stalled);
    }

    /// Holds back the data of the next `COPY ... FROM STDIN` a server begins, and whatever its
    /// client sends after it, until the hold is released; once, on that connection alone.
    ///
    /// The server has answered the `COPY` before its client sends data, so it waits inside the
    /// statement while the data is held: every other connection, and a later `COPY`, goes on.
    pub fn hold_copy(&self) -> Held {
        let hold = Arc::new(Hold {
            taken: AtomicBool::new(false),
            released: watch::Sender::new(false),
        });
        *self.shared.copy.lock() = Some(Arc::clone(&hold));
        Held(hold)
    }

    /// Holds each message of a connection made from now on for `delay`, each way, from the moment
    /// it arrives: messages that arrive together, as statements sent at once do, are held
    /// together, so a round trip takes twice `delay` more, however many messages it carries.
    ///
    /// Cuts, holds and stalls fall on messages as the delay lets them go.
    pub fn delay(&self, delay: Duration) {
        *self.shared.delay.lock() = delay;
    }

    /// What the clients of every connection made through the proxy asked, so far.
    pub fn counts(&self) -> Counts {
        self.shared.tally.counts()
    }
}

impl Drop for Proxy {
    /// Ends the proxy's connections with it.
    fn drop(&mut self) {
        self.accepting.abort();
    }
}

/// Forwards each connection `listener` accepts to `upstream`, in a task the set ends with it.
async fn accept(listener: TcpListener, upstream: (String, u16), shared: Arc<Shared>) {
    let mut connections = JoinSet::new();
    loop {
        let Ok((client, _)) = listener.accept().await else {
            // An error that lasts, as one of no file descriptors left, is waited out, not spun on.
            time::sleep(ACCEPT_BACKOFF).await;
            continue;
        };
        let cuts = shared.cuts.subscribe();
        connections.spawn(serve(client, upstream.clone(), Arc::clone(&shared), cuts));
        while connections.try_join_next().is_some() {}
    }
}

/// Forwards `client` to a connection of its own to `upstream`, until either ends or the proxy
/// cuts it.
async fn serve(
    client: TcpStream,
    upstream: (String, u16),
    shared: Arc<Shared>,
    mut cuts: watch::Receiver<u64>,
) {
    let Ok(server) = TcpStream::connect(upstream).await else {
        return;
    };
    for stream in [&client, &server] {
        stream.set_nodelay(true).ok();
    }
    tokio::select! {
        biased;
        _ = cuts.changed() => {}
        _ = forward_both(client, server, &shared) => {}
    }
}

/// The answers, by number, at which a connection's cuts fall, which its two directions share.
///
/// The server answers the startup message, each query, each sync and each function call with one
/// `ReadyForQuery`, but for a sync it reads in copy-in mode, which it ignores (see [`Asks`]).
#[derive(Debug, Default)]
struct Link {
    /// The answer that is held back, after which the connection is cut; 0 for none.
    held: AtomicU64,
    /// The answer after which, returned, the connection is cut; 0 for none.
    last: AtomicU64,
    /// How many times the server entered copy-in mode, as its `CopyInResponse` says.
    copies: AtomicU64,
    /// What the cut that falls on an answer tells once it fires, set where its query is taken,
    /// before the query is forwarded.
    fired: Mutex<Option<Arc<AtomicBool>>>,
    /// The round trip the client is in, which its two directions share.
    trip: Mutex<Trip>,
}

impl Link {
    /// Tells the cut that falls on an answer, where one does, that it fired.
    fn fire(&self) {
        if let Some(fired) = self.fired.lock().take() {
            fired.store(true, Ordering::SeqCst);
        }
    }
}

/// What a client asked that the server answers with one `ReadyForQuery` each, counted as the
/// server counts it.
#[derive(Debug)]
struct Asks {
    /// The asks so far, the startup message's included, which is answered once the login is done.
    asked: u64,
    /// The syncs sent since the last Execute, while nothing else has been.
    synced: Option<u64>,
    /// The times the server entered copy-in mode that are counted here.
    copies: u64,
}

impl Asks {
    /// Counts a message of type `kind` the client sends.
    ///
    /// A copy-in the extended protocol starts enters copy-in mode at its Execute, so the server
    /// ignores each sync sent right after it. The copy's first data, its end or its failure takes
    /// those syncs back, where the server's `CopyInResponse` says the copy began: a `COPY` that
    /// failed at its Execute entered no copy-in mode and answered them.
    fn count(&mut self, kind: u8, link: &Link) {
        match kind {
            b'Q' | b'F' => {
                self.asked += 1;
                self.synced = None;
            }
            b'S' => {
                self.asked += 1;
                self.synced = self.synced.map(|synced| synced + 1);
            }
            b'E' => self.synced = Some(0),
            b'H' => {}
            b'd' | b'c' | b'f' => {
                let entered = link.copies.load(Ordering::SeqCst);
                if entered > self.copies {
                    self.copies = entered;
                    self.asked -= self.synced.unwrap_or(0);
                }
                self.synced = None;
            }
            _ => self.synced = None,
        }
    }
}

/// Forwards the client's startup message, then each message both ways, until one direction ends;
/// each message once the proxy's delay has passed since it arrived, where it has one.
async fn forward_both(client: TcpStream, server: TcpStream, shared: &Shared) -> io::Result<()> {
    let (client_read, client_write) = client.into_split();
    let (server_read, server_write) = server.into_split();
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
async fn forward_messages<R: AsyncRead + Unpin>(
    [client_read, server_read]: [R; 2],
    [mut client_write, mut server_write]: [OwnedWriteHalf; 2],
    shared: &Shared,
) -> io::Result<()> {
    let mut client_read = BufReader::new(client_read);
    let mut stalled = shared.stalled.subscribe();
    startup(
        &mut client_read,
        [&mut client_write, &mut server_write],
        &mut stalled,
    )
    .await?;
    let link = Link::default();
    tokio::select! {
        biased;
        ended = frontend(client_read, server_write, (shared, &link), stalled.clone()) => ended,
        ended = backend(BufReader::new(server_read), client_write, &link, stalled) => ended,
    }
}

/// Forwards the client's startup message, which has no type byte, to the server; declines each
/// request for encryption before it.
async fn startup(
    from: &mut (impl AsyncRead + Unpin),
    [client, server]: [&mut OwnedWriteHalf; 2],
    stalled: &mut watch::Receiver<bool>,
) -> io::Result<()> {
    loop {
        let mut length = [0; 4];
        from.read_exact(&mut length).await?;
        let mut message = length.to_vec();
        message.resize(length_of(length, 8)?, 0);
        from.read_exact(&mut message[4..]).await?;
        let code = u32::from_be_bytes([message[4], message[5], message[6], message[7]]);
        if message.len() == 8 && ENCRYPTION_REQUESTS.contains(&code) {
            forward(client, b"N", stalled).await?;
            continue;
        }
        return forward(server, &message, stalled).await;
    }
}

/// Forwards the client's messages to the server, but where a query takes a cut that falls
/// before it, and from the first data of a `COPY` that takes a hold until it is released.
async fn frontend(
    mut from: impl AsyncRead + Unpin,
    mut to: OwnedWriteHalf,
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
            hold.taken.store(true, Ordering::SeqCst);
            hold.released().await;
        }
        let asked = asks.asked;
        let cut = if message[0] == b'Q' {
            shared.take(&message[5..])
        } else {
            None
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

/// Forwards the server's messages to the client, but those of the answer a cut holds back, and
/// ends once the answer a cut falls after has come.
async fn backend(
    mut from: impl AsyncRead + Unpin,
    mut to: OwnedWriteHalf,
    link: &Link,
    mut stalled: watch::Receiver<bool>,
) -> io::Result<()> {
    let (mut message, mut answered) = (Vec::new(), 0);
    loop {
        read_message(&mut from, &mut message).await?;
        // Counted before the client can see it, and so before the client sends the copy's data.
        if message[0] == b'G' {
            link.copies.fetch_add(1, Ordering::SeqCst);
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

/// Writes `bytes` to `to`, once the proxy is not stalled.
async fn forward(
    to: &mut OwnedWriteHalf,
    bytes: &[u8],
    stalled: &mut watch::Receiver<bool>,
) -> io::Result<()> {
    stalled
        .wait_for(|stalled| !*stalled)
        .await
        .map(drop)
        .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))?;
    to.write_all(bytes).await
}
