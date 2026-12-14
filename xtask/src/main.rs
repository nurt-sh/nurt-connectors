//! The repository's automation: what a change reaches, the jobs CI runs for it, and what the
//! recipes run over (ADR 0007); the bar each connector meets; and the commits the lockfiles lock
//! git sources to, each on its repository's `main`.

#![forbid(unsafe_code)]

mod affected;
mod bar;
mod changes;
mod coverage;
mod needs;
mod plan;
mod repository;
mod select;
mod sources;

#[cfg(test)]
mod testing;

use std::fs;
use std::io::{self, Write as _};
use std::path::PathBuf;

use anyhow::{Context as _, ensure};
use clap::{Parser, Subcommand};

use crate::plan::{Event, Plan};
use crate::repository::Repository;
use crate::select::Part;

/// The repository's automation.
#[derive(Debug, Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Print what a change reaches and the jobs a run needs for it.
    Plan {
        /// The revision the change is compared with, from the commit where the two meet; every
        /// package where none is given, or where it cannot be read.
        #[arg(long)]
        base: Option<String>,
        /// The revision of the change; the working tree, its files not yet added included, where
        /// none is given.
        #[arg(long, requires = "base")]
        head: Option<String>,
        /// The run the plan is for.
        #[arg(long, value_enum, default_value = "pull-request")]
        event: Event,
        /// For the nightly run, the commit of the last green night: each package that declares
        /// its mutants and whose own directory holds a path changed since that commit runs the
        /// mutants of its change against it.
        #[arg(long)]
        since: Option<String>,
        /// Print the lines a workflow step writes to `GITHUB_OUTPUT`, a matrix each, instead of
        /// the plan as a person reads it.
        #[arg(long)]
        github: bool,
    },
    /// Print what a recipe runs over: the packages its leading words name, those with a
    /// library, the servers their tests start, and how many words named them.
    Select {
        /// The part the recipe runs.
        #[arg(value_enum)]
        part: Part,
        /// The recipe's arguments.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        words: Vec<String>,
    },
    /// Print the nextest arguments a package declares for a part, one a line.
    Arguments {
        #[arg(value_enum)]
        part: Part,
        package: String,
    },
    /// Print the arguments of the engine's check of what a package ships, one a line: the
    /// binaries it ships, and its features that add a test's or certification's surface.
    Ships { package: String },
    /// Print the coverage floors a package declares, and the pattern of the files its coverage
    /// leaves out.
    Coverage { package: String },
    /// Print the cases a package's properties that send them to a server draw each night, as it
    /// declares them; an empty line where it declares none.
    Properties { package: String },
    /// Print the files of a coverage report least covered by lines, each with its lines and
    /// branches covered, which the package's totals can hide.
    Lowest {
        /// The report, an llvm-cov JSON export, as `just coverage` writes it.
        report: PathBuf,
        /// How many files to print.
        #[arg(long, default_value_t = 10)]
        count: usize,
    },
    /// Print the features a package's bench needs, joined by commas, refusing a bench the package
    /// does not have.
    Bench { package: String, bench: String },
    /// Print what `just examples` runs for the examples named: a line of the Rust examples, a
    /// line of the CLI examples, then a line for each connector the CLI examples run, its
    /// package and the binaries it ships.
    Examples { names: Vec<String> },
    /// Check that each connector meets the bar `CONTRIBUTING.md`'s definition of done sets, in what
    /// its manifest and its files show, but for what it owes, and print what each owes.
    Bar,
    /// Check that each package a workspace's lockfile locks to a git repository is at a commit on
    /// that repository's `main`, fetching each repository's `main` once, and print each
    /// lockfile's commits.
    Sources,
}

fn main() -> anyhow::Result<()> {
    let root = workspace_root();
    let repository = Repository::load(&root)?;
    let printed = match Cli::parse().command {
        Command::Plan {
            base,
            head,
            event,
            since,
            github,
        } => {
            let (affected, changes) =
                changes::reached(&repository, &root, base.as_deref(), head.as_deref());
            let mut plan = Plan::new(&repository, &affected, event)?;
            if let Some(since) = since {
                ensure!(
                    event == Event::Nightly,
                    "--since names the last green night, which only the nightly run reads"
                );
                let night = changes::changed(&root, &since, Some("HEAD"))?;
                plan.diff_mutants(&repository, &night.paths, &night.since);
            }
            if github {
                plan.outputs()?
            } else {
                plan::render(&plan, &affected, event, &changes)
            }
        }
        Command::Select { part, words } => select::select(&repository, part, &words)?.lines(),
        Command::Arguments { part, package } => select::arguments(&repository, part, &package)?,
        Command::Ships { package } => select::ships(&repository, &package)?,
        Command::Coverage { package } => select::coverage(&repository, &package)?,
        Command::Properties { package } => select::properties(&repository, &package)?,
        Command::Lowest { report, count } => {
            let text = fs::read_to_string(&report)
                .with_context(|| format!("reading {}", report.display()))?;
            coverage::lowest(&text, &root, count)?
        }
        Command::Bench { package, bench } => select::bench(&repository, &package, &bench)?,
        Command::Examples { names } => select::examples_run(&repository, &names)?,
        Command::Bar => bar::check(&root, &repository)?,
        Command::Sources => sources::check(&root)?,
    };
    io::stdout().write_all(printed.as_bytes())?;
    Ok(())
}

/// The repository root, one level above this crate's manifest.
fn workspace_root() -> PathBuf {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    manifest_dir
        .parent()
        .expect("xtask sits one level below the repository root")
        .to_path_buf()
}
