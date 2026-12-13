//! Waiting for the server in a container to answer, and saying why it did not.

use std::process::Stdio;
use std::time::Duration;

use tokio::process::Command;
use tokio::time::{self, Instant};

use super::{ATTEMPT_LIMIT, COMMAND_LIMIT, Container, READY_LIMIT, run};
use crate::postgres::error::{SetupError, told};
use crate::postgres::{Target, connect};

/// Waits until the server answers on its port, which it does only after the image has set it up;
/// fails at once, with what the container wrote, where the container ends first.
///
/// Where a process of the container was killed at its memory limit, as the runtime says, the
/// failure names the limit: Docker says so of any process, Podman only of the container's own.
pub(super) async fn wait_ready(target: &Target, container: &Container) -> Result<(), SetupError> {
    let deadline = Instant::now() + READY_LIMIT;
    loop {
        let attempt = time::timeout(ATTEMPT_LIMIT, connect(target, "postgres")).await;
        let reason = match attempt {
            Ok(Ok(_)) => return Ok(()),
            Ok(Err(error)) => told(&error, &target.parts("postgres")),
            Err(_) => format!("no answer in {ATTEMPT_LIMIT:?}"),
        };
        let state = inspect(container).await;
        if let Some(State {
            exited: Some(code),
            killed_at,
        }) = state
        {
            let logs = logs(container).await;
            return Err(match killed_at {
                None => SetupError::Exited {
                    code,
                    last: reason,
                    logs,
                },
                Some(memory) => SetupError::KilledForMemory {
                    code,
                    limit: memory,
                    last: reason,
                    logs,
                },
            });
        }
        if Instant::now() >= deadline {
            let logs = logs(container).await;
            return Err(match state.and_then(|state| state.killed_at) {
                None => SetupError::NotReady {
                    limit: READY_LIMIT,
                    last: reason,
                    logs,
                },
                Some(memory) => SetupError::NotReadyKilledForMemory {
                    limit: READY_LIMIT,
                    memory,
                    last: reason,
                    logs,
                },
            });
        }
        time::sleep(Duration::from_millis(250)).await;
    }
}

/// What the runtime says of a container's state.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct State {
    /// The code it exited with, where it has ended; none while it runs.
    pub(super) exited: Option<i64>,
    /// Its memory limit, in bytes, where the runtime says a process of it was killed at it.
    pub(super) killed_at: Option<u64>,
}

/// The container's state; none where the runtime cannot say, as of a container already removed.
async fn inspect(container: &Container) -> Option<State> {
    let format = "{{.State.Running}} {{.State.ExitCode}} {{.State.OOMKilled}} \
                  {{.HostConfig.Memory}}";
    let arguments = ["inspect", "--format", format, &container.name];
    let printed = run(&container.runtime, &arguments).await.ok()?;
    state(&printed)
}

/// A container's state, from what `inspect` prints of it: whether it runs, its exit code, whether
/// a process of it was killed for its memory, and its memory limit.
pub(super) fn state(printed: &str) -> Option<State> {
    let mut fields = printed.split(' ');
    let (Some(running), Some(code), Some(killed), Some(limit), None) = (
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
    ) else {
        return None;
    };
    let exited = match running {
        "true" => None,
        "false" => Some(code.parse().ok()?),
        _ => return None,
    };
    let killed_at = match killed {
        "true" => limit.parse().ok(),
        _ => None,
    };
    Some(State { exited, killed_at })
}

/// The last lines the container's processes wrote, empty where the runtime cannot say.
///
/// The runtime prints what they wrote to standard output and to standard error apart, and the
/// server writes its log to standard error: both are kept, standard output's first.
async fn logs(container: &Container) -> String {
    let mut command = Command::new(&container.runtime);
    command
        .args(["logs", "--tail", "30", &container.name])
        .stdin(Stdio::null())
        .kill_on_drop(true);
    match time::timeout(COMMAND_LIMIT, command.output()).await {
        Ok(Ok(output)) => {
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            format!("{}\n{}", stdout.trim(), stderr.trim())
                .trim()
                .to_owned()
        }
        _ => String::new(),
    }
}
