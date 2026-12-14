//! A network of the testkit's own, a bridge of the runtime's that containers join beside its
//! default one or in its place: a pair's, on which a standby reaches its primary by its container's
//! name, and a server's a test silences, which the test cuts the server from.

use std::ffi::{OsStr, OsString};
use std::net::IpAddr;
use std::process;

use super::{Container, LABEL, NAME_PREFIX, run};
use crate::postgres::error::SetupError;
use crate::postgres::token;

/// A network of the runtime's that the testkit made, labelled with the process that owns it, as
/// its containers are, so the watchdog and a later sweep remove it once they are gone.
#[derive(Debug)]
pub(crate) struct Network {
    runtime: OsString,
    name: String,
}

impl Network {
    /// A new network of `runtime`'s, named as a container is, after this process.
    pub(crate) async fn create(runtime: &OsStr) -> Result<Self, SetupError> {
        let owner = process::id();
        let name = format!("{NAME_PREFIX}{owner}-{}", token());
        let label = format!("{LABEL}={owner}");
        run(runtime, &["network", "create", "--label", &label, &name])
            .await
            .map_err(|source| SetupError::Network {
                what: "creating a network of the testkit's",
                source,
            })?;
        Ok(Self {
            runtime: runtime.to_owned(),
            name,
        })
    }

    /// The network's name, which a container is started on with `--network`.
    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    /// Joins `container`, running, to the network, beside the networks it is on.
    pub(crate) async fn join(&self, container: &Container) -> Result<(), SetupError> {
        run(
            &self.runtime,
            &["network", "connect", &self.name, container.name()],
        )
        .await
        .map(drop)
        .map_err(|source| SetupError::Network {
            what: "joining a server to a network of the testkit's",
            source,
        })
    }

    /// Cuts `container` from the network: its interface on it goes, with no word to a peer, so
    /// what either side sends the other on it is lost.
    pub(crate) async fn leave(&self, container: &Container) -> Result<(), SetupError> {
        run(
            &self.runtime,
            &["network", "disconnect", &self.name, container.name()],
        )
        .await
        .map(drop)
        .map_err(|source| SetupError::Network {
            what: "cutting a server from a network of the testkit's",
            source,
        })
    }

    /// The address `container` has on the network; none where it is not on it, or the runtime
    /// cannot say.
    pub(crate) async fn address(&self, container: &Container) -> Option<IpAddr> {
        let format = format!(
            "{{{{with index .NetworkSettings.Networks \"{}\"}}}}{{{{.IPAddress}}}}{{{{end}}}}",
            self.name
        );
        let printed = run(
            &self.runtime,
            &["inspect", "--format", &format, container.name()],
        )
        .await
        .ok()?;
        printed.trim().parse().ok()
    }

    /// Removes the network, which no container may be on.
    pub(crate) async fn remove(&self) {
        run(&self.runtime, &["network", "rm", &self.name])
            .await
            .ok();
    }
}
