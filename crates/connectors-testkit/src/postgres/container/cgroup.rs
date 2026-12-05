//! Where a server's container keeps its cgroup on the host, whose files count what the server's
//! processes hold of memory: found from the container's first process, as the host sees it.
//!
//! The lookup is the runtime's `inspect` and the host's `/proc`, which Docker and Podman both
//! give; it has run against Docker's containers on cgroup v2 alone, and is unproven on Podman. A
//! runtime whose daemon runs in a virtual machine, as Docker Desktop's and a Podman machine's do,
//! names a process of the machine's: its cgroup path does not hold the container's id, so it is
//! not taken.

use std::ffi::OsStr;
use std::fs;
use std::path::PathBuf;

use super::{LABEL, find_runtime, run};
use crate::Postgres;

/// The port the server listens on inside its container, which the container publishes.
const SERVER_PORT: &str = "5432/tcp";

/// Where the host mounts its cgroup hierarchy, version 2.
const HIERARCHY: &str = "/sys/fs/cgroup";

impl Postgres {
    /// The directory of the cgroup of the server's container on this host: the container the
    /// testkit started for it, or else the testkit's container that publishes the port the server
    /// is reached on here; none where the server is in neither, or the host keeps no cgroup of the
    /// container's with a memory controller.
    pub(crate) async fn cgroup(&self) -> Option<PathBuf> {
        let target = &self.target;
        match &self.container {
            Some(container) => cgroup(&container.runtime, &container.name).await,
            None if matches!(target.host.as_str(), "localhost" | "127.0.0.1" | "::1") => {
                published(target.port).await
            }
            None => None,
        }
    }
}

/// The directory of the cgroup of the testkit's container, whichever process started it, that
/// publishes the server's port on this host as `port`, as a server `NURT_TEST_POSTGRES_URL` names
/// is reached; none where no such container answers.
pub(super) async fn published(port: u16) -> Option<PathBuf> {
    let runtime = find_runtime().await.ok()?;
    let label = format!("label={LABEL}");
    let names = run(
        &runtime,
        &["ps", "--filter", &label, "--format", "{{.Names}}"],
    )
    .await
    .ok()?;
    let port = port.to_string();
    for name in names.lines() {
        let Ok(ports) = run(&runtime, &["port", name, SERVER_PORT]).await else {
            continue;
        };
        let publishes = ports
            .lines()
            .any(|line| line.rsplit_once(':').is_some_and(|(_, at)| at == port));
        if publishes {
            return cgroup(&runtime, name).await;
        }
    }
    None
}

/// The cgroup directory of the container `name` of `runtime`: its first process's, as
/// `/proc/<pid>/cgroup` names it, where that path holds the container's id and the directory has
/// a memory controller.
async fn cgroup(runtime: &OsStr, name: &str) -> Option<PathBuf> {
    let format = "{{.Id}} {{.State.Pid}}";
    let inspected = run(runtime, &["inspect", "--format", format, name])
        .await
        .ok()?;
    let (id, pid) = inspected.trim().split_once(' ')?;
    let listed = fs::read_to_string(format!("/proc/{pid}/cgroup")).ok()?;
    let path = listed.lines().find_map(|line| line.strip_prefix("0::"))?;
    if id.is_empty() || !path.contains(id) {
        return None;
    }
    let directory = PathBuf::from(HIERARCHY).join(path.trim_start_matches('/'));
    directory.join("memory.max").is_file().then_some(directory)
}
