//! The commands a console block may hold: a closed set, so that no command a reader copies goes
//! unchecked.

#[cfg(test)]
mod tests;

use std::path::{Component, Path};

use crate::Failure;

/// The only variable a command may name, which the harness gives its own working directory.
pub(crate) const WORKING_DIRECTORY: &str = "$PWD";

/// A command of a console block, as the harness runs it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Command {
    /// `cd <dir>`, into the example's directory from the repository's root.
    Cd(String),
    /// `docker compose up --detach --wait`, for which the harness takes a database of its own.
    Up,
    /// `docker compose down --volumes`, after which no command reaches the server.
    Down,
    /// `export <name>=<value>`.
    Export { name: String, value: String },
    /// `rm -rf <dir>`, of a directory beneath the example's.
    Remove(String),
    /// `mkdir -m 700 <dir>`, of a directory beneath the example's.
    MakeDirectory(String),
    /// `docker compose exec [-T] postgres psql …`, whose SQL the harness runs itself.
    Psql(Psql),
    /// `sqlite3 <database> <sql>`, which the harness runs itself.
    Sqlite { path: String, sql: String },
    /// `nurt …`, which the harness runs as it is written: its words after `nurt`.
    Nurt(Vec<String>),
}

/// What a `psql` in the server's container runs, and how it prints.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Psql {
    /// The role it logs in as, `-U`.
    pub(crate) user: String,
    /// The database it logs in to, `-d`.
    pub(crate) database: String,
    /// `-q`: it prints no command's tag.
    pub(crate) quiet: bool,
    /// `-t` and `-A`: it prints rows alone, each column's text joined by `|`.
    pub(crate) rows: bool,
    /// `-v ON_ERROR_STOP=1`: a statement's error ends it, with a status that is not 0.
    pub(crate) stops: bool,
    /// The SQL of each `-c`, each run as one query.
    pub(crate) statements: Vec<String>,
    /// The file `<` gives it, of the example's directory, run as one query.
    pub(crate) file: Option<String>,
}

/// The words of a shell that a command may not hold: pipes, lists and redirections of output.
const REFUSED_WORDS: [&str; 7] = ["|", "||", "&&", ";", "&", ">", ">>"];

/// The command `text` is, as a shell splits it.
pub(crate) fn parse(text: &str) -> Result<Command, Failure> {
    let words = shlex::split(text).ok_or_else(|| Failure::new("its quotes do not close"))?;
    if words
        .iter()
        .any(|word| REFUSED_WORDS.contains(&word.as_str()) || word.starts_with('>'))
    {
        return Err(Failure::new(
            "it pipes, lists or redirects output, which no step may",
        ));
    }
    if text.replace(WORKING_DIRECTORY, "").contains('$') {
        return Err(Failure::new(
            "it names a variable, where a command names none but `$PWD`",
        ));
    }
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    if let ["nurt", rest @ ..] = words.as_slice() {
        return Ok(Command::Nurt(
            rest.iter().map(|word| (*word).to_owned()).collect(),
        ));
    }
    if text.contains(WORKING_DIRECTORY) {
        return Err(Failure::new("only a `nurt` command names `$PWD`"));
    }
    let command = match words.as_slice() {
        ["cd", dir] => Command::Cd((*dir).to_owned()),
        ["docker", "compose", "up", "--detach", "--wait"] => Command::Up,
        ["docker", "compose", "down", "--volumes"] => Command::Down,
        ["export", assignment] => match assignment.split_once('=') {
            Some((name, value)) => Command::Export {
                name: name.to_owned(),
                value: value.to_owned(),
            },
            None => return Err(Failure::new("an export names a variable and its value")),
        },
        ["rm", "-rf", dir] => Command::Remove(beneath(dir)?),
        ["mkdir", "-m", "700", dir] => Command::MakeDirectory(beneath(dir)?),
        ["docker", "compose", "exec", rest @ ..] => Command::Psql(psql(rest)?),
        ["sqlite3", path, sql] => Command::Sqlite {
            path: beneath(path)?,
            sql: (*sql).to_owned(),
        },
        _ => return Err(Failure::new("it is no command the harness runs")),
    };
    Ok(command)
}

/// `path`, a path of the example's directory: relative, and going up none.
fn beneath(path: &str) -> Result<String, Failure> {
    let normal = |part: Component<'_>| matches!(part, Component::Normal(_));
    if path.is_empty() || !Path::new(path).components().all(normal) {
        return Err(Failure::new(
            "a path it names is no path beneath the example's directory",
        ));
    }
    Ok(path.to_owned())
}

/// The `psql` in the server's container that the words after `docker compose exec` run.
fn psql(words: &[&str]) -> Result<Psql, Failure> {
    let words = match words {
        ["-T", rest @ ..] => rest,
        _ => words,
    };
    let ["postgres", "psql", options @ ..] = words else {
        return Err(Failure::new(
            "compose runs `psql` in the service `postgres` alone",
        ));
    };
    let mut psql = Psql::default();
    let (mut tuples, mut unaligned) = (false, false);
    let mut options = options.iter();
    while let Some(option) = options.next() {
        let mut value = || {
            options
                .next()
                .map(|value| (*value).to_owned())
                .ok_or_else(|| Failure::new(format!("psql's {option} takes a value")))
        };
        match *option {
            "-U" => psql.user = value()?,
            "-d" => psql.database = value()?,
            "-c" => psql.statements.push(value()?),
            "<" => psql.file = Some(beneath(&value()?)?),
            "-v" if value()? == "ON_ERROR_STOP=1" => psql.stops = true,
            flags if flags.len() > 1 && flags.starts_with('-') && !flags.starts_with("--") => {
                for flag in flags.chars().skip(1) {
                    match flag {
                        'q' => psql.quiet = true,
                        't' => tuples = true,
                        'A' => unaligned = true,
                        _ => {
                            return Err(Failure::new(format!(
                                "psql's -{flag} is no option the harness takes"
                            )));
                        }
                    }
                }
            }
            _ => {
                return Err(Failure::new(format!(
                    "psql's {option} is no option the harness takes"
                )));
            }
        }
        if psql.file.is_some() && !options.as_slice().is_empty() {
            return Err(Failure::new("psql's `<` comes last"));
        }
    }
    psql.rows = tuples && unaligned;
    checked(psql)
}

/// `psql`, where it runs as the harness runs it: each `-c` or a file, quietly, a file stopping at
/// its first error.
fn checked(psql: Psql) -> Result<Psql, Failure> {
    if psql.statements.is_empty() == psql.file.is_none() {
        return Err(Failure::new(
            "psql runs either each `-c` or a file `<` gives it",
        ));
    }
    if !psql.quiet || (psql.file.is_some() && !psql.stops) {
        return Err(Failure::new(
            "psql runs with -q, and a file with -v ON_ERROR_STOP=1",
        ));
    }
    Ok(psql)
}
