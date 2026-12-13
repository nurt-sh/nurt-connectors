//! A command run as at a terminal, and what of what it prints is compared.
//!
//! `nurt` prints a result in its full layout only where its standard output is a terminal, so the
//! harness gives it a pseudo-terminal there, and a pipe for its standard error, where nothing then
//! animates. What a run prints holds its bytes, its time and its rate, which differ from run to
//! run: those are masked, on both sides, before a comparison.

#[cfg(test)]
mod tests;

use std::fs::File;
use std::io::{ErrorKind, Read as _};
use std::process::{ExitStatus, Stdio};
use std::sync::LazyLock;
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::Duration;

use nix::pty::{self, Winsize};
use regex::Regex;
use tokio::io::AsyncReadExt as _;
use tokio::process::Command;

use crate::Failure;

/// The size of the pseudo-terminal, a terminal's as it opens, 80 columns by 24 rows: `nurt` wraps
/// a result to its terminal's width, so a README shows a line wrapped where such a terminal
/// wraps it.
const COLUMNS: u16 = 80;

/// The rows of the pseudo-terminal, beside [`COLUMNS`].
const ROWS: u16 = 24;

/// How long the pseudo-terminal's reader waits, once the command has ended, for what is left.
const DRAINED: Duration = Duration::from_secs(10);

/// What `nurt` prints that differs from run to run, each with what it is masked as: a duration,
/// a rate of rows and a count of bytes, in the forms its results print them.
///
/// The command line prints every duration one way: under a minute in seconds to the tenth
/// (`0.8s`, `2s`), then in minutes and whole seconds (`1m 5s`), then in hours, minutes and whole
/// seconds (`1h 2m 5s`).
static MASKS: LazyLock<[(Regex, &str); 3]> = LazyLock::new(|| {
    let mask = |pattern: &str| Regex::new(pattern).expect("a pattern that parses");
    [
        (mask(r"\b((\d+h )?\d+m )?\d+(\.\d)?s\b"), "<time>"),
        (mask(r"\d+(\.\d+)?[kM]? rows/s"), "<rate>"),
        (mask(r"\d+(\.\d+)? (B|KiB|MiB|GiB|TiB)\b"), "<bytes>"),
    ]
});

/// How a command ended, and what it printed on each stream.
#[derive(Debug)]
pub(crate) struct Ended {
    pub(crate) status: ExitStatus,
    /// Its standard output, as the terminal took it, each line ending in `\n`.
    pub(crate) stdout: String,
    pub(crate) stderr: String,
}

/// Runs `command` with its standard output on a pseudo-terminal, within `bound`.
pub(crate) async fn run(mut command: Command, bound: Duration) -> Result<Ended, Failure> {
    let size = Winsize {
        ws_row: ROWS,
        ws_col: COLUMNS,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    let opened = pty::openpty(Some(&size), None).map_err(|error| failed("opening", &error))?;
    // Copies closed on exec, so no other process this harness spawns holds the terminal open.
    let master = opened
        .master
        .try_clone()
        .map_err(|error| failed("copying", &error))?;
    let slave = opened
        .slave
        .try_clone()
        .map_err(|error| failed("copying", &error))?;
    drop(opened);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::from(slave))
        .stderr(Stdio::piped());
    let mut child = command
        .spawn()
        .map_err(|error| Failure::new(format!("the command does not start: {error}")))?;
    drop(command);
    let (reading, read) = reader(File::from(master))?;
    let mut stderr = child.stderr.take().expect("standard error is piped");
    let ended = async {
        let mut said = Vec::new();
        let (status, _) = tokio::join!(child.wait(), stderr.read_to_end(&mut said));
        (status, said)
    };
    let Ok((status, said)) = tokio::time::timeout(bound, ended).await else {
        return Err(Failure::new(format!(
            "the command does not end within {bound:?}"
        )));
    };
    let status = status.map_err(|error| Failure::new(format!("waiting for it: {error}")))?;
    let printed = read
        .recv_timeout(DRAINED)
        .map_err(|_| Failure::new("its terminal stays open after it ends"))?;
    reading
        .join()
        .map_err(|_| Failure::new("the terminal's reader panicked"))?;
    Ok(Ended {
        status,
        stdout: String::from_utf8_lossy(&printed).replace('\r', ""),
        stderr: String::from_utf8_lossy(&said).into_owned(),
    })
}

/// Reads `master` to its end on a thread of its own, the pseudo-terminal answering no async
/// read: the thread, and what hands over all it read.
fn reader(mut master: File) -> Result<(JoinHandle<()>, mpsc::Receiver<Vec<u8>>), Failure> {
    let (sent, read) = mpsc::channel();
    let reading = move || {
        let mut printed = Vec::new();
        let mut buffer = [0_u8; 4096];
        loop {
            match master.read(&mut buffer) {
                Ok(0) => break,
                Ok(count) => printed.extend_from_slice(&buffer[..count]),
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                // Linux answers a read of a terminal no process holds open any more with `EIO`.
                Err(_) => break,
            }
        }
        sent.send(printed).ok();
    };
    let thread = std::thread::Builder::new()
        .name("terminal".to_owned())
        .spawn(reading)
        .map_err(|error| Failure::new(format!("starting the terminal's reader: {error}")))?;
    Ok((thread, read))
}

fn failed(what: &str, error: &dyn std::error::Error) -> Failure {
    Failure::new(format!("{what} a pseudo-terminal failed: {error}"))
}

/// `lines` as they are compared: each run of spaces one space, the trailing empty lines left
/// out, and, where `masked`, what differs from run to run masked.
pub(crate) fn compared<'a>(lines: impl IntoIterator<Item = &'a str>, masked: bool) -> Vec<String> {
    let mut compared: Vec<String> = lines
        .into_iter()
        .map(|line| {
            let mut line = line.to_owned();
            if masked {
                for (pattern, name) in MASKS.iter() {
                    line = pattern.replace_all(&line, *name).into_owned();
                }
            }
            line.split_whitespace().collect::<Vec<_>>().join(" ")
        })
        .collect();
    while compared.last().is_some_and(String::is_empty) {
        compared.pop();
    }
    compared
}
