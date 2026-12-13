//! The CLI examples of the repository, found by their directories, each held to its files and
//! run.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use connectors_testkit::Postgres;
use regex::Regex;

use crate::Failure;
use crate::command::{self, Command};
use crate::compose::Compose;
use crate::machine::Machine;
use crate::postgres::Parts;
use crate::session;
use crate::steps::Session;

/// The directory beneath `examples/` that holds the Rust examples' workspace, and no CLI example.
const RUST: &str = "rust";

/// The variable naming the directory `just examples` builds the binaries into: `nurt` and each
/// connector's, by the name a host finds it by, `nurt-connector-<name>`.
const BINARIES: &str = "NURT_EXAMPLES_BIN";

/// A variable a document reads, `${env:<name>}`.
static REFERENCE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\$\{env:([A-Za-z_][A-Za-z0-9_]*)\}").expect("a pattern"));

/// A connector a document names, `connector: <id>`.
static CONNECTOR: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(?m)^\s*connector:\s*"?([A-Za-z0-9_.-]+)"#).expect("a pattern"));

/// A CLI example: a directory `examples/<connector>/<example>/` holding a `nurt.yaml`.
#[derive(Debug)]
pub struct Example {
    connector: String,
    /// Its own name, its directory's, beside its connector's.
    short: String,
    dir: PathBuf,
}

/// The repository's `examples/`.
fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// Every CLI example of the repository, by its name.
pub fn examples() -> Result<Vec<Example>, Failure> {
    let mut examples = Vec::new();
    for connector in directories(&root())? {
        if connector == RUST {
            continue;
        }
        for example in directories(&root().join(&connector))? {
            let dir = root().join(&connector).join(&example);
            if !dir.join("nurt.yaml").is_file() {
                return Err(Failure::new(format!(
                    "examples/{connector}/{example}/ holds no nurt.yaml: a CLI example is its files"
                )));
            }
            examples.push(Example {
                connector: connector.clone(),
                short: example,
                dir,
            });
        }
    }
    Ok(examples)
}

/// The names of the directories in `dir`, in order.
fn directories(dir: &Path) -> Result<Vec<String>, Failure> {
    let listing =
        |error: std::io::Error| Failure::new(format!("listing {}: {error}", dir.display()));
    let mut names = Vec::new();
    for entry in fs::read_dir(dir).map_err(listing)? {
        let path = entry.map_err(listing)?.path();
        if path.is_dir()
            && let Some(name) = path.file_name().and_then(|name| name.to_str())
        {
            names.push(name.to_owned());
        }
    }
    names.sort();
    Ok(names)
}

impl Example {
    /// Its name, `<connector>-<example>`, by which `just examples` names it.
    pub fn name(&self) -> String {
        format!("{}-{}", self.connector, self.short)
    }

    /// Its directory from the repository's root, as its README's first command enters it.
    fn relative(&self) -> String {
        format!("examples/{}/{}", self.connector, self.short)
    }

    /// Runs its README's session, after holding its files to what the session needs.
    ///
    /// It returns early, having said why, where no server or no sandbox can be had, unless
    /// `NURT_REQUIRE_POSTGRES` or `NURT_REQUIRE_SANDBOX` asks for one.
    pub fn run(&self) -> Result<(), Failure> {
        let read = |file: &str| {
            fs::read_to_string(self.dir.join(file))
                .map_err(|error| Failure::new(format!("reading {file}: {error}")))
        };
        let steps = session::steps(&read("README.md")?)?;
        let mut commands = Vec::new();
        for (index, step) in steps.iter().enumerate() {
            let command = command::parse(&step.command).map_err(|failure| {
                Failure::new(format!(
                    "step {} of the session, `{}`: {failure}",
                    index + 1,
                    step.named()
                ))
            })?;
            commands.push(command);
        }
        let document = read("nurt.yaml")?;
        let compose = Compose::parse(&read("compose.yaml")?);
        let references: Vec<String> = REFERENCE
            .captures_iter(&document)
            .map(|captured| captured[1].to_owned())
            .collect();
        self.check(&commands, &references, &compose)?;
        let binaries = std::env::var_os(BINARIES)
            .map(PathBuf::from)
            .filter(|dir| dir.is_dir())
            .ok_or_else(|| {
                Failure::new(format!(
                    "{BINARIES} names no directory of binaries: `just examples` builds them"
                ))
            })?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|error| Failure::new(format!("starting a runtime: {error}")))?;
        let connectors = CONNECTOR
            .captures_iter(&document)
            .filter_map(|captured| Some(captured[1].rsplit('.').next()?.to_owned()))
            .collect::<Vec<_>>();
        runtime.block_on(async {
            let Some(postgres) = Postgres::shared().await else {
                return Ok(());
            };
            if cfg!(target_os = "linux") && !connectors_testkit::certify::spawnable() {
                return Ok(());
            }
            let database = postgres.database().await;
            let machine = Machine::new(&self.dir, &binaries)?;
            machine.install(&binaries, &connectors).await?;
            let session = Session::new(machine, database, compose, references);
            session.run(&steps, commands).await
        })
    }

    /// Holds the example to what its session needs: a row of the examples' index, a compose
    /// project of its name, a first command that enters its directory, and each connection
    /// string its document reads exported as compose's server is reached.
    fn check(
        &self,
        commands: &[Command],
        references: &[String],
        compose: &Compose,
    ) -> Result<(), Failure> {
        let index = fs::read_to_string(root().join("README.md"))
            .map_err(|error| Failure::new(format!("reading the examples' index: {error}")))?;
        let linked = format!("({}/{})", self.connector, self.short);
        if !index.contains(&linked) {
            return Err(Failure::new(
                "the examples' index, examples/README.md, links no row to it",
            ));
        }
        if compose.name.as_deref() != Some(self.name().as_str()) {
            return Err(Failure::new(format!(
                "compose.yaml names its project otherwise: `name: {}` keeps its containers its own",
                self.name()
            )));
        }
        let entering = commands
            .iter()
            .skip(1)
            .any(|command| matches!(command, Command::Cd(_)));
        if commands.first() != Some(&Command::Cd(self.relative())) || entering {
            return Err(Failure::new(format!(
                "the session's first command, and its only `cd`, is `cd {}`, from the root",
                self.relative()
            )));
        }
        let composed = Parts::of(compose)?;
        for reference in references {
            let value = commands.iter().find_map(|command| match command {
                Command::Export { name, value } if name == reference => Some(value),
                _ => None,
            });
            let Some(value) = value else {
                return Err(Failure::new(format!("the session exports no {reference}")));
            };
            let differing =
                Parts::parse(value).map_or(Some("form"), |parts| parts.differing(&composed));
            if let Some(part) = differing {
                return Err(Failure::new(format!(
                    "the {reference} the session exports is not compose's: its {part} differs"
                )));
            }
        }
        Ok(())
    }
}
