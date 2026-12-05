//! Waiting for the server in a container to answer, and saying why it did not.

use std::{process::Stdio, time::Duration};

use tokio::{
    process::Command,
    time::{self, Instant},
};

use super::{ATTEMPT_LIMIT, COMMAND_LIMIT, Container, READY_LIMIT, run};
use crate::postgres::{Target, connect, error::SetupError};

/// Waits until the server answers on its port, which it does only after the image has set it up;
/// fails at once, with what the container wrote, where the container ends first.
pub(super) async fn wait_ready(target: &Target, container: &Container) -> Result<(), SetupError> {
    let deadline = Instant::now() + READY_LIMIT;
    loop {
        let attempt = time::timeout(ATTEMPT_LIMIT, connect(target, "postgres")).await;
        let reason = match attempt {
            Ok(Ok(_)) => return Ok(()),
            Ok(Err(error)) => error.to_string(),
            Err(_) => format!("no answer in {ATTEMPT_LIMIT:?}"),
        };
        if let Some(ending) = ended(container).await {
            let logs = logs(container).await;
            return Err(match ending {
                Ending::Exited { code } => SetupError::Exited {
                    code,
                    last: reason,
                    logs,
                },
                Ending::KilledForMemory { code, limit } => SetupError::KilledForMemory {
                    code,
                    limit,
                    last: reason,
                    logs,
                },
            });
        }
        if Instant::now() >= deadline {
            return Err(SetupError::NotReady {
                limit: READY_LIMIT,
                last: reason,
                logs: logs(container).await,
            });
        }
        time::sleep(Duration::from_millis(250)).await;
    }
}

/// How a container that has ended did.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Ending {
    /// It exited with `code`.
    Exited { code: i64 },
    /// It exited with `code`, and the runtime says a process of it was killed at its memory limit
    /// of `limit` bytes.
    KilledForMemory { code: i64, limit: u64 },
}

/// How the container ended, where it has ended; none where it runs, or where the runtime cannot
/// say, as of a container already removed.
async fn ended(container: &Container) -> Option<Ending> {
    let format = "{{.State.Running}} {{.State.ExitCode}} {{.State.OOMKilled}} \
                  {{.HostConfig.Memory}}";
    let arguments = ["inspect", "--format", format, &container.name];
    let state = run(&container.runtime, &arguments).await.ok()?;
    ending(&state)
}

/// How a container ended, from what `inspect` prints of its state: whether it runs, its exit code,
/// whether a process of it was killed for its memory, and its memory limit; none where it runs.
///
/// Docker says a process was killed for its memory as soon as one was, Podman only once the
/// container has ended of it.
pub(super) fn ending(state: &str) -> Option<Ending> {
    let mut fields = state.split(' ');
    let (Some("false"), Some(code), Some(killed), Some(limit), None) = (
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
    ) else {
        return None;
    };
    let code = code.parse().ok()?;
    Some(match (killed, limit.parse()) {
        ("true", Ok(limit)) => Ending::KilledForMemory { code, limit },
        _ => Ending::Exited { code },
    })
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
