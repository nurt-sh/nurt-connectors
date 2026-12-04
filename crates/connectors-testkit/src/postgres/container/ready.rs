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
        if let Some(code) = ended(container).await {
            return Err(SetupError::Exited {
                code,
                last: reason,
                logs: logs(container).await,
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

/// The code the container ended with, where it has ended; none where it runs, or where the
/// runtime cannot say, as of a container already removed.
async fn ended(container: &Container) -> Option<i64> {
    let format = "{{.State.Running}} {{.State.ExitCode}}";
    let arguments = ["inspect", "--format", format, &container.name];
    let state = run(&container.runtime, &arguments).await.ok()?;
    match state.split_once(' ')? {
        ("false", code) => code.parse().ok(),
        _ => None,
    }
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
