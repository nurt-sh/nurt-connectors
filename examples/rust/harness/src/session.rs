//! A README's console blocks: the commands a user copies from them, and what each prints.

#[cfg(test)]
mod tests;

use crate::Failure;

/// The fence that opens a console block, whose commands the harness runs.
const OPENS: &str = "```console";

/// The fence that closes any block.
const CLOSES: &str = "```";

/// One command of a README's console blocks, and what it prints.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Step {
    /// The command as a user copies it, the lines it continues on joined by a space.
    pub(crate) command: String,
    /// What it prints on standard output, a line each, as the README shows it.
    pub(crate) printed: Vec<String>,
}

impl Step {
    /// The command as a failure names it: an `export` without its value, which may be a
    /// connection string.
    pub(crate) fn named(&self) -> String {
        match self.command.split_once('=') {
            Some((head, _)) if self.command.starts_with("export ") => format!("{head}=…"),
            _ => self.command.clone(),
        }
    }
}

/// The steps of every console block of `readme`, in order, as one session.
///
/// A line that starts with `$ ` is a command, which a line ending in ` \` continues on the next;
/// every other line of a block is what the command before it prints.
pub(crate) fn steps(readme: &str) -> Result<Vec<Step>, Failure> {
    let mut steps: Vec<Step> = Vec::new();
    let (mut in_block, mut continued) = (false, false);
    for line in readme.lines() {
        if !in_block {
            in_block = line.trim_end() == OPENS;
            continue;
        }
        if line.starts_with(CLOSES) {
            if continued {
                return Err(Failure::new("a console block ends on a continued command"));
            }
            in_block = false;
        } else if continued {
            let (text, more) = continuing(line.trim_start());
            if let Some(step) = steps.last_mut() {
                step.command.push(' ');
                step.command.push_str(text);
            }
            continued = more;
        } else if let Some(command) = line.strip_prefix("$ ") {
            let (text, more) = continuing(command);
            steps.push(Step {
                command: text.to_owned(),
                printed: Vec::new(),
            });
            continued = more;
        } else if let Some(step) = steps.last_mut() {
            step.printed.push(line.to_owned());
        } else {
            return Err(Failure::new(
                "a console block prints before its first command",
            ));
        }
    }
    if in_block {
        return Err(Failure::new("a console block is never closed"));
    }
    if steps.is_empty() {
        return Err(Failure::new("the README shows no console block"));
    }
    Ok(steps)
}

/// `line` without the ` \` that continues it on the next line, and whether it had one.
fn continuing(line: &str) -> (&str, bool) {
    match line.strip_suffix('\\') {
        Some(text) => (text.trim_end(), true),
        None => (line, false),
    }
}
