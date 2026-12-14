//! What removes a container of the testkit, its named volume, the networks of the testkit's it is
//! on and its private directory once the process that started them is gone: a watchdog each start
//! leaves running, and a sweep each start makes of what an earlier process left.
//!
//! An owner is told by its process id, looked up in this process's own pid namespace: the
//! processes that share a runtime's daemon are taken to share one pid namespace (ADR 0003).

use std::ffi::OsStr;
use std::os::unix::process::CommandExt as _;
use std::path::Path;
use std::process::{self, Stdio};
use std::{env, fs};

use tokio::process::Command;

use super::{Container, LABEL, NAME_PREFIX, run};
use crate::postgres::error::SetupError;

/// Waits for the owning process to end, then removes what it left: its containers, then its
/// named volumes and its networks, which no container then holds, and its files.
const WATCHDOG: &str = r#"while kill -0 "$1" 2>/dev/null; do sleep 1; done
for id in $("$2" ps -aq --filter "label=$3"); do "$2" rm -f -v "$id" >/dev/null 2>&1; done
for volume in $("$2" volume ls -q --filter "label=$3"); do "$2" volume rm -f "$volume" >/dev/null 2>&1; done
for network in $("$2" network ls -q --filter "label=$3"); do "$2" network rm "$network" >/dev/null 2>&1; done
rm -rf "$4""#;

/// Starts a process that removes the container, its volume, the networks of the process's and the
/// files once this one has ended, however it ended.
///
/// It is in a process group of its own, so an interrupt of the terminal's does not reach it.
pub(super) fn watch(container: &Container, owner: u32) -> Result<(), SetupError> {
    process::Command::new("sh")
        .args(["-c", WATCHDOG, "sh", &owner.to_string()])
        .arg(&container.runtime)
        .arg(format!("{LABEL}={owner}"))
        .arg(&container.directory)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()
        .map(drop)
        .map_err(SetupError::Watchdog)
}

/// Removes the containers of processes that are gone, which their own cleanup did not, then their
/// named volumes and their networks, which no container then holds, then their private
/// directories.
pub(super) async fn sweep(runtime: &OsStr) {
    let filter = format!("label={LABEL}");
    let containers = run(
        runtime,
        &[
            "ps",
            "--all",
            "--filter",
            &filter,
            "--format",
            "{{.ID}} {{.Names}}",
        ],
    )
    .await;
    for line in containers.as_deref().unwrap_or_default().lines() {
        let Some((id, name)) = line.split_once(' ') else {
            continue;
        };
        if left(name).await {
            run(runtime, &["rm", "--force", "--volumes", id]).await.ok();
        }
    }
    let volumes = run(
        runtime,
        &["volume", "ls", "--filter", &filter, "--format", "{{.Name}}"],
    )
    .await;
    for name in volumes.as_deref().unwrap_or_default().lines() {
        if left(name).await {
            run(runtime, &["volume", "rm", "--force", name]).await.ok();
        }
    }
    let networks = run(
        runtime,
        &[
            "network",
            "ls",
            "--filter",
            &filter,
            "--format",
            "{{.Name}}",
        ],
    )
    .await;
    for name in networks.as_deref().unwrap_or_default().lines() {
        if left(name).await {
            run(runtime, &["network", "rm", name]).await.ok();
        }
    }
    sweep_directories(&env::temp_dir()).await;
}

/// Removes the private directories in `root` of processes that are gone, each holding a CA, a
/// server's key and its `pg_hba.conf`, which their watchdog would have removed had it lived.
///
/// Only a directory goes, never what a link of its name leads to.
pub(super) async fn sweep_directories(root: &Path) {
    let Ok(entries) = fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let directory = entry.file_type().is_ok_and(|kind| kind.is_dir());
        let name = entry.file_name();
        if directory && left(&name.to_string_lossy()).await {
            fs::remove_dir_all(entry.path()).ok();
        }
    }
}

/// Whether `name`, a container's, a volume's or a private directory's of the testkit, was left by
/// a process that is gone.
async fn left(name: &str) -> bool {
    match owner_of(name) {
        Some(owner) => owner != process::id() && !is_alive(owner).await,
        None => false,
    }
}

/// The process a container's, a volume's or a private directory's name says started it.
pub(super) fn owner_of(name: &str) -> Option<u32> {
    let (owner, _) = name.strip_prefix(NAME_PREFIX)?.split_once('-')?;
    owner.parse().ok()
}

/// Whether the process is running, whoever's it is.
///
/// Where that cannot be told, it is: nothing is removed on a guess.
pub(super) async fn is_alive(owner: u32) -> bool {
    if Path::new("/proc/self").exists() {
        return Path::new(&format!("/proc/{owner}")).exists();
    }
    // `ps` lists another user's process, which `kill -0` is refused to signal.
    let status = Command::new("ps")
        .args(["-p", &owner.to_string()])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .status()
        .await;
    status.map_or(true, |status| status.success())
}
