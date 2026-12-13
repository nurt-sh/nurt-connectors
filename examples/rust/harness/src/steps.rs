//! A CLI example's session, run a step at a time on its machine, against its database.

use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::time::Duration;

use connectors_testkit::Database;

use crate::Failure;
use crate::command::{Command, WORKING_DIRECTORY};
use crate::compose::Compose;
use crate::machine::Machine;
use crate::session::Step;
use crate::{postgres, sqlite, terminal};

/// How long one command may take, a run of `nurt` among them, before the session fails.
const BOUND: Duration = Duration::from_secs(300);

/// A session under way: where it runs, against what, and what its commands have set.
#[derive(Debug)]
pub(crate) struct Session {
    machine: Machine,
    database: Database,
    compose: Compose,
    /// The variables the example's document reads, `${env:<name>}`, each a connection string.
    references: Vec<String>,
    /// The variables the session has exported, as `nurt` is given them.
    exported: Vec<(String, String)>,
    /// Whether the server is up, as `docker compose up` brings it.
    up: bool,
}

impl Session {
    /// A session on `machine`, against `database`, of an example whose compose file says
    /// `compose` and whose document reads the variables `references`.
    pub(crate) fn new(
        machine: Machine,
        database: Database,
        compose: Compose,
        references: Vec<String>,
    ) -> Self {
        Self {
            machine,
            database,
            compose,
            references,
            exported: Vec::new(),
            up: false,
        }
    }

    /// Runs each of `steps`, each as its command of `commands` says, and holds what each prints
    /// to what its step shows.
    pub(crate) async fn run(
        mut self,
        steps: &[Step],
        commands: Vec<Command>,
    ) -> Result<(), Failure> {
        for (index, (step, command)) in steps.iter().zip(commands).enumerate() {
            // What ran is on record where the session passes too.
            println!("step {}: {}", index + 1, step.named());
            if let Err(failure) = self.step(step, command).await {
                let said = format!(
                    "step {} of the session, `{}`: {failure}",
                    index + 1,
                    step.named()
                );
                return Err(Failure::new(postgres::scrubbed(&said, &self.database)));
            }
        }
        Ok(())
    }

    async fn step(&mut self, step: &Step, command: Command) -> Result<(), Failure> {
        let io = |error: std::io::Error| Failure::new(error.to_string());
        let (printed, masked) = match command {
            // Held to the example's directory before the session starts.
            Command::Cd(_) => (Vec::new(), false),
            Command::Up => {
                self.up = true;
                (Vec::new(), false)
            }
            Command::Down => {
                self.up = false;
                (Vec::new(), false)
            }
            Command::Export { name, value } => {
                let value = if self.references.contains(&name) {
                    postgres::connection_string(&self.database)
                } else {
                    value
                };
                self.exported.push((name, value));
                (Vec::new(), false)
            }
            Command::Remove(dir) => {
                let path = self.machine.work.join(dir);
                if path.exists() {
                    fs::remove_dir_all(path).map_err(io)?;
                }
                (Vec::new(), false)
            }
            Command::MakeDirectory(dir) => {
                let path = self.machine.work.join(dir);
                fs::create_dir(&path).map_err(io)?;
                fs::set_permissions(path, fs::Permissions::from_mode(0o700)).map_err(io)?;
                (Vec::new(), false)
            }
            Command::Psql(psql) => {
                if !self.up {
                    return Err(Failure::new(
                        "psql reaches no server until `docker compose up`",
                    ));
                }
                let work = &self.machine.work;
                let printed = postgres::psql(&self.database, &psql, &self.compose, work).await?;
                (printed, false)
            }
            Command::Sqlite { path, sql } => {
                (sqlite::query(&self.machine.work.join(path), &sql)?, false)
            }
            Command::Nurt(words) => (self.nurt(&words).await?, true),
        };
        compare(step, &printed, masked)
    }

    /// What `nurt <words>` prints at a terminal, `$PWD` naming the copy of the example it runs in:
    /// a failure where it exits other than 0, or prints a part of the database's connection.
    async fn nurt(&self, words: &[String]) -> Result<Vec<String>, Failure> {
        let work =
            self.machine.work.to_str().ok_or_else(|| {
                Failure::new("the machine's directory has a path that is not text")
            })?;
        let mut arguments: Vec<String> = words
            .iter()
            .map(|word| word.replace(WORKING_DIRECTORY, work))
            .collect();
        // macOS has no sandbox: its user passes this, as each README says.
        if cfg!(target_os = "macos") {
            arguments.push("--trust-binaries".to_owned());
        }
        let mut command = self.machine.command(&self.machine.nurt);
        command
            .args(&arguments)
            .envs(self.exported.iter().map(|(name, value)| (name, value)))
            .env("TERM", "xterm-256color")
            .env("NO_COLOR", "1");
        let ended = terminal::run(command, BOUND).await?;
        for (part, value) in postgres::secrets(&self.database) {
            if ended.stdout.contains(value) || ended.stderr.contains(value) {
                return Err(Failure::new(format!(
                    "`nurt` printed the database's {part}"
                )));
            }
        }
        if !ended.status.success() {
            return Err(Failure::new(format!(
                "`nurt` exits {:?}, having printed\n{}\nand on its standard error\n{}",
                ended.status.code(),
                ended.stdout,
                ended.stderr
            )));
        }
        Ok(ended.stdout.lines().map(str::to_owned).collect())
    }
}

/// Holds what a command `printed` to what its `step` shows, each as [`terminal::compared`] has
/// it, with what differs from run to run masked where `masked` says.
fn compare(step: &Step, printed: &[String], masked: bool) -> Result<(), Failure> {
    let shown = terminal::compared(step.printed.iter().map(String::as_str), masked);
    let compared = terminal::compared(printed.iter().map(String::as_str), masked);
    if shown == compared {
        return Ok(());
    }
    Err(Failure::new(format!(
        "it prints\n{}\nwhere the README shows\n{}",
        printed.join("\n"),
        step.printed.join("\n")
    )))
}
