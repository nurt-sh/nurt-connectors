//! What removes a container of the testkit, its named volume and its files once the process that
//! started them is gone: a watchdog each start leaves running, and a sweep each start makes of
//! what an earlier process left.

use std::{
    ffi::OsStr,
    os::unix::process::CommandExt as _,
    path::Path,
    process::{self, Stdio},
};

use tokio::process::Command;

use super::{Container, LABEL, NAME_PREFIX, run};
use crate::postgres::error::SetupError;

/// Waits for the owning process to end, then removes what it left: its containers, then its
/// named volumes, which no container then holds, and its files.
const WATCHDOG: &str = r#"while kill -0 "$1" 2>/dev/null; do sleep 1; done
for id in $("$2" ps -aq --filter "label=$3"); do "$2" rm -f -v "$id" >/dev/null 2>&1; done
for volume in $("$2" volume ls -q --filter "label=$3"); do "$2" volume rm -f "$volume" >/dev/null 2>&1; done
rm -rf "$4""#;

/// Starts a process that removes the container, its volume and the files once this one has
/// ended, however it ended.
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
/// named volumes, which no container then holds.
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
}

/// Whether `name`, a container's or a volume's of the testkit, was left by a process that is gone.
async fn left(name: &str) -> bool {
    match owner_of(name) {
        Some(owner) => owner != process::id() && !is_alive(owner).await,
        None => false,
    }
}

/// The process a container's or a volume's name says started it.
pub(super) fn owner_of(name: &str) -> Option<u32> {
    let (owner, _) = name.strip_prefix(NAME_PREFIX)?.split_once('-')?;
    owner.parse().ok()
}

/// Whether the process is running.
///
/// Where that cannot be told, it is: a container is never removed on a guess.
pub(super) async fn is_alive(owner: u32) -> bool {
    if Path::new("/proc/self").exists() {
        return Path::new(&format!("/proc/{owner}")).exists();
    }
    let status = Command::new("sh")
        .args(["-c", "kill -0 \"$1\"", "sh", &owner.to_string()])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .status()
        .await;
    status.map_or(true, |status| status.success())
}
