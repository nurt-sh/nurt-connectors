//! A server a test cuts from a network of its own, as a network goes silent: neither end of a
//! connection on it hears a word of the other's, nor that the other is gone.
//!
//! A proxy cannot be that network. Its system answers its peers for it whatever it forwards: it
//! acknowledges their data and their keepalive probes, so a peer that waits to read hears nothing
//! amiss, and only one that writes into a window the proxy stopped reading notices. A network
//! that drops what either end sends leaves both to notice by their own probes and timeouts,
//! which is what the connector's liveness is held to.

use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use tokio::net::TcpStream;
use tokio::time;

use super::container::{Container, Network};
use super::error::SetupError;
use super::{Database, Failure, Postgres, Purpose, missing, started};

/// The port a server listens on in its container, at its address on a network.
const PORT: u16 = 5432;

/// How long this process may take to reach the server at its address on its network as it starts,
/// past which a container's own address is taken to be out of reach here.
const REACH_LIMIT: Duration = Duration::from_secs(5);

impl Postgres {
    /// A server of the caller's own, as [`dedicated`](Self::dedicated) starts one, on a network
    /// of its own beside the network its port is published on, which [`silence`](Self::silence)
    /// cuts it from; `None` where none can run, or where this process cannot reach a container's own
    /// address, as under rootless Podman or Docker Desktop.
    ///
    /// A client reaches it on that network at the address
    /// [`on_its_network`](Self::on_its_network) gives a database. Its published port, which
    /// [`Database::admin`] dials, is on the runtime's default network, which a silence leaves as
    /// it is.
    ///
    /// # Panics
    ///
    /// Where `NURT_REQUIRE_POSTGRES=1` and no server can run, or none of its own address can be
    /// reached here, and where a server that should start does not.
    pub async fn silenceable() -> Option<Self> {
        match on_a_network().await {
            Ok(postgres) => Some(postgres),
            Err(failure) => {
                missing(&failure);
                None
            }
        }
    }

    /// `database` as a client reaches it on the server's network of its own, at the server's
    /// address there, in the clear or over TLS that does not check the server's name: its
    /// certificate is for `localhost`.
    ///
    /// The address may change as the server rejoins its network ([`speak`](Self::speak)): a
    /// client dials the address this gives after.
    ///
    /// # Panics
    ///
    /// Where the server has no network of its own, as one [`silenceable`](Self::silenceable)
    /// started has, or is cut from it now.
    pub async fn on_its_network(&self, database: &Database) -> Database {
        let address = self.address().await.unwrap_or_else(|| {
            panic!(
                "the server is not on a network of its own now: `silenceable` starts one that \
                 is, and `speak` joins it again"
            )
        });
        Database {
            host: address.to_string(),
            port: PORT,
            ..database.clone()
        }
    }

    /// Cuts the server from its network of its own, as a network goes silent: its interface on
    /// it goes, with no word to a peer, so what each end of a connection on it sends the other is
    /// lost, and each notices only by its own probes and timeouts.
    ///
    /// A connection made through the published port goes on.
    ///
    /// # Panics
    ///
    /// Where the server has no network of its own, or the runtime refuses.
    pub async fn silence(&self) {
        let (network, container) = self.silenceable_parts();
        network
            .leave(container)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }

    /// Joins the server to its network of its own again, at an address
    /// [`on_its_network`](Self::on_its_network) then gives, which may be another than before: a
    /// connection the silence fell on stays lost, and a client dials anew.
    ///
    /// # Panics
    ///
    /// Where the server has no network of its own, or the runtime refuses.
    pub async fn speak(&self) {
        let (network, container) = self.silenceable_parts();
        network
            .join(container)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }

    /// The server's address on its network of its own; none where it has none, or is cut from it.
    async fn address(&self) -> Option<IpAddr> {
        let (network, container) = (self.network.as_ref()?, self.container.as_ref()?);
        network.address(container).await
    }

    /// The server's network of its own, and its container.
    fn silenceable_parts(&self) -> (&Network, &Container) {
        match (&self.network, &self.container) {
            (Some(network), Some(container)) => (network, container),
            _ => panic!("the server has no network of its own: `silenceable` starts one that has"),
        }
    }

    /// Joins the server to its network of its own, and checks that this process reaches it there.
    async fn joined(&self) -> Result<(), Failure> {
        let (network, container) = self.silenceable_parts();
        network.join(container).await.map_err(Failure::Broken)?;
        let Some(address) = self.address().await else {
            return Err(Failure::Broken(SetupError::Server {
                what: "reading the server's address on its network",
                told: "the runtime gave none".to_owned(),
            }));
        };
        let dialled = time::timeout(
            REACH_LIMIT,
            TcpStream::connect(SocketAddr::new(address, PORT)),
        )
        .await;
        match dialled {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(error)) => Err(unreachable(&error.to_string())),
            Err(_) => Err(unreachable(&format!("no answer in {REACH_LIMIT:?}"))),
        }
    }
}

/// A server of the caller's own, joined to a network of its own, at whose address there this
/// process reaches it; what it started is removed where a later step fails.
async fn on_a_network() -> Result<Postgres, Failure> {
    let mut postgres = started(Purpose::Test).await?;
    let runtime = postgres
        .container
        .as_ref()
        .expect("a server of the test's own is the testkit's")
        .runtime();
    let network = match Network::create(runtime).await {
        Ok(network) => network,
        Err(reason) => {
            postgres.remove().await;
            return Err(Failure::Broken(reason));
        }
    };
    postgres.network = Some(network);
    if let Err(reason) = postgres.joined().await {
        postgres.remove().await;
        return Err(reason);
    }
    Ok(postgres)
}

/// Why a server's address on its network of its own is out of reach here, as `why` says.
fn unreachable(why: &str) -> Failure {
    Failure::Unavailable(format!(
        "a server's own address on a network of the runtime's is out of reach of this process \
         ({why}), as it is under rootless Podman or Docker Desktop: a silenced server needs one \
         it reaches"
    ))
}
