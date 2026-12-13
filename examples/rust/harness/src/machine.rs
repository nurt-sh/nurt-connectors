//! The machine a CLI example runs on: a directory of its own, holding the `nurt` a user's path
//! finds, the connectors it installs, its own configuration, and a copy of the example.

use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use tempfile::TempDir;
use tokio::process::Command;

use crate::Failure;

/// The failure of `what`, which an I/O error ended.
fn io(what: &'static str) -> impl Fn(std::io::Error) -> Failure {
    move |error| Failure::new(format!("{what}: {error}"))
}

/// What a user's environment holds that the harness passes on: where to find programs, home
/// and the directory of temporary files.
const KEPT: [&str; 3] = ["PATH", "HOME", "TMPDIR"];

/// A directory standing in for a user's machine, removed with it.
#[derive(Debug)]
pub(crate) struct Machine {
    _dir: TempDir,
    /// The `nurt` its path finds.
    pub(crate) nurt: PathBuf,
    /// Its `XDG_DATA_HOME`, where `nurt connector install` puts the connectors.
    data: PathBuf,
    /// Its `XDG_CONFIG_HOME`, which holds no host file of the operator's.
    config: PathBuf,
    /// The copy of the example its commands run in.
    pub(crate) work: PathBuf,
}

impl Machine {
    /// A machine whose `nurt` is that of `binaries`, with a copy of each file of the example's
    /// directory `example`.
    pub(crate) fn new(example: &Path, binaries: &Path) -> Result<Self, Failure> {
        // Short names: a long path would push what `nurt` prints past a terminal's line.
        let dir = tempfile::Builder::new()
            .prefix("nx")
            .tempdir()
            .map_err(io("making the machine's directory"))?;
        let made = |name: &str| -> Result<PathBuf, Failure> {
            let made = dir.path().join(name);
            fs::create_dir(&made).map_err(io("making a directory of the machine"))?;
            fs::set_permissions(&made, fs::Permissions::from_mode(0o700))
                .map_err(io("making a directory of the machine its user's alone"))?;
            Ok(made)
        };
        let (bin, data, config, work) = (made("b")?, made("d")?, made("c")?, made("e")?);
        let nurt = bin.join("nurt");
        fs::copy(binaries.join("nurt"), &nurt).map_err(io("copying nurt"))?;
        let entries = fs::read_dir(example).map_err(io("listing the example"))?;
        for entry in entries {
            let path = entry.map_err(io("listing the example"))?.path();
            if path.is_file()
                && let Some(name) = path.file_name()
            {
                fs::copy(&path, work.join(name)).map_err(io("copying the example"))?;
            }
        }
        Ok(Self {
            _dir: dir,
            nurt,
            data,
            config,
            work,
        })
    }

    /// `program`, run in the copy of the example, in an environment of the machine's own: the
    /// user's path with the machine's `nurt` ahead of it, and nothing else of the harness's, so
    /// no host file, collector or log level of this machine's user changes what it does.
    pub(crate) fn command(&self, program: &Path) -> Command {
        let mut command = Command::new(program);
        command
            .current_dir(&self.work)
            .env_clear()
            .envs(
                KEPT.iter()
                    .filter_map(|name| Some((name, std::env::var_os(name)?))),
            )
            .env("PATH", self.path())
            .env("XDG_DATA_HOME", &self.data)
            .env("XDG_CONFIG_HOME", &self.config)
            .env("LC_ALL", "C.UTF-8")
            .stdin(Stdio::null())
            .kill_on_drop(true);
        command
    }

    /// The machine's path: the directory of its `nurt`, then the user's.
    fn path(&self) -> OsString {
        let mut path = self.nurt.parent().map(OsString::from).unwrap_or_default();
        if let Some(user) = std::env::var_os("PATH") {
            path.push(":");
            path.push(user);
        }
        path
    }

    /// Installs, as a user installs it, the binary `nurt-connector-<name>` of `binaries` for each
    /// of `connectors`.
    pub(crate) async fn install(
        &self,
        binaries: &Path,
        connectors: &[String],
    ) -> Result<(), Failure> {
        for name in connectors {
            let binary = binaries.join(format!("nurt-connector-{name}"));
            let installed = self
                .command(&self.nurt)
                .args(["connector", "install"])
                .arg(&binary)
                .output()
                .await
                .map_err(|error| Failure::new(format!("installing {name}: {error}")))?;
            if !installed.status.success() {
                let said = String::from_utf8_lossy(&installed.stderr);
                return Err(Failure::new(format!(
                    "`nurt connector install` of nurt-connector-{name} exits {:?}: {said}",
                    installed.status.code()
                )));
            }
        }
        Ok(())
    }
}
