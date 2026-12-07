//! Certification of a connector in each placement: in process, where a probe reads back what a
//! destination published; spawned from its binary, as a host spawns it; and listening over
//! mutual TLS.

use std::fmt;
use std::marker::PhantomData;
use std::path::Path;
use std::sync::Arc;

use nurt_certify::{ConnectorRef, Identity, Remote, Target};
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::testing::Probe;
use nurt_connector::{
    BoxFuture, ConnectContext, ConnectorId, PublishedReader, PublishedRows, ReadBack, Result,
    TableRef, readable_destination_factory,
};
use nurt_host::{Bubblewrap, Local};
use nurt_testkit::tls::Pki;
use tokio::process::Child;

/// The variable that tells a binary built for coverage where to write its counts, which a binary
/// spawned with the test's own access is given.
const PROFILE: &str = "LLVM_PROFILE_FILE";

/// Whether a binary [`spawned`] here can run: on macOS, which makes no sandbox, always; elsewhere,
/// where the sandbox nurt ships can be made.
///
/// Where none can be made, it says why the test that asked does not run, as that test then
/// returns.
///
/// # Panics
///
/// Where no sandbox can be made and `NURT_REQUIRE_SANDBOX` asks for one.
pub fn spawnable() -> bool {
    if cfg!(target_os = "macos") {
        return true;
    }
    match Bubblewrap::new().usable() {
        Ok(()) => true,
        Err(unusable) => {
            nurt_testkit::process::without_sandbox(&unusable);
            false
        }
    }
}

/// The connector binary at `binary`, answering to `id`, spawned for each connection as a host
/// spawns it: inside the sandbox nurt ships, granted the network where `network` says so; on
/// macOS, which makes no sandbox, with the test's own access.
///
/// # Panics
///
/// Where `id` is no connector id.
pub fn spawned(binary: &Path, id: &str, network: bool) -> Target {
    let reference = ConnectorRef::new(connector_id(id)).path(binary);
    if cfg!(target_os = "macos") {
        let local = Local::trusting_binaries().env_passthrough(PROFILE);
        return Target::spawned(local, reference);
    }
    let reference = if network {
        reference.network()
    } else {
        reference
    };
    Target::spawned(Local::sandboxed(Bubblewrap::new()), reference)
}

/// The connector binary at `binary`, answering to `id`, started listening over mutual TLS on a
/// free port of the loopback, with certificates made for it and for the host that reaches it; and
/// what stops it once dropped.
///
/// # Panics
///
/// Where `id` is no connector id, or the binary does not start or say where it listens.
pub async fn listening(binary: &Path, id: &str) -> (Target, Listening) {
    let pki = Pki::new("ca");
    let (connector, endpoint) = nurt_testkit::tls::listening(&pki, binary).await;
    let host = pki.client("host");
    let identity = Identity {
        cert: host.cert,
        key: host.key,
    };
    let reference = ConnectorRef::new(connector_id(id)).endpoint(endpoint);
    let target = Target::listening(Remote::new(identity, pki.ca()), reference);
    (target, Listening { connector, pki })
}

/// A connector binary [`listening`]: its process, killed once this drops, and the certificates it
/// and its host present, removed then.
///
/// Its process leads a group of its own, which is killed when the test's process ends however it
/// ends: a test killed outright leaves no connector listening.
pub struct Listening {
    connector: Child,
    pki: Pki,
}

impl Drop for Listening {
    fn drop(&mut self) {
        // Its kill is sent, not waited for, before its certificates are removed; one that has
        // already ended is left as it is.
        self.connector.start_kill().ok();
    }
}

impl fmt::Debug for Listening {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Listening")
            .field("pid", &self.connector.id())
            .field("certificates", &self.pki.dir())
            .finish()
    }
}

/// `id`, which a test names, as a connector id.
fn connector_id(id: &str) -> ConnectorId {
    ConnectorId::parse(id).expect("a test names a connector by a valid id")
}

/// What drops a column of a table as someone outside the pipeline would.
type Dropping = Box<dyn Fn(&TableRef, &str) -> BoxFuture<'static, Result<()>> + Send + Sync>;

/// A probe that reads a destination's tables through its own `ReadBack`, and drops a
/// column as someone outside the pipeline would, through `drop`.
pub struct ReadingProbe<D> {
    reader: Arc<dyn PublishedReader>,
    drop: Dropping,
    destination: PhantomData<fn() -> D>,
}

impl<D: ReadBack> ReadingProbe<D> {
    /// A probe reading what destination `D`, connected with `config` as certification connects
    /// it, published, which drops a column through `drop`.
    ///
    /// # Errors
    ///
    /// Why `D` did not connect with `config`.
    pub async fn connect(
        config: serde_json::Value,
        drop: impl Fn(&TableRef, &str) -> BoxFuture<'static, Result<()>> + Send + Sync + 'static,
    ) -> Result<Self> {
        let (_, reader) = readable_destination_factory::<D>()
            .connect_reading(config, ConnectContext::new())
            .await?;
        Ok(Self {
            reader,
            drop: Box::new(drop),
            destination: PhantomData,
        })
    }
}

impl<D> fmt::Debug for ReadingProbe<D> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReadingProbe")
            .finish_non_exhaustive()
    }
}

impl<D: Send + Sync> Probe for ReadingProbe<D> {
    fn published<'a>(&'a self, table: &'a TableRef) -> BoxFuture<'a, Result<Vec<RecordBatch>>> {
        Box::pin(PublishedRows::gather(self.reader.as_ref(), table))
    }

    fn drops_columns(&self) -> bool {
        true
    }

    fn drop_column<'a>(
        &'a self,
        table: &'a TableRef,
        column: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        (self.drop)(table, column)
    }
}
