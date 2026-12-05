//! What a server's container holds of memory and how often it met its limit, read from the files
//! of its cgroup on the host.
//!
//! The kernel keeps those files in memory, so a read never waits on a disk, and reading them asks
//! nothing of the server.

use std::fs;
use std::io::{self, ErrorKind};
use std::path::PathBuf;

/// The memory of a server's container, as its cgroup counts it.
#[derive(Clone, Debug)]
pub struct Memory {
    directory: PathBuf,
}

/// How often a server's container met its memory limit, since it started.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemoryEvents {
    /// Times its processes' memory reached the limit and the kernel reclaimed some to stay under
    /// it (`max` of `memory.events`).
    pub reached: u64,
    /// Processes the kernel killed at the limit (`oom_kill` of `memory.events`).
    pub killed: u64,
}

impl Memory {
    pub(crate) const fn new(directory: PathBuf) -> Self {
        Self { directory }
    }

    /// Bytes the server's processes hold that the kernel cannot reclaim: their anonymous and
    /// shared memory, its shared buffers among it (`anon` and `shmem` of `memory.stat`), and not
    /// the page cache of what it wrote, which the kernel reclaims, writing it back, as the limit
    /// nears.
    pub fn held(&self) -> io::Result<u64> {
        let stat = self.read("memory.stat")?;
        Ok(value(&stat, "anon")? + value(&stat, "shmem")?)
    }

    /// The limit, in bytes; none where the container has none.
    pub fn limit(&self) -> io::Result<Option<u64>> {
        let limit = self.read("memory.max")?;
        match limit.trim() {
            "max" => Ok(None),
            bytes => bytes
                .parse()
                .map(Some)
                .map_err(|_| unreadable("memory.max", bytes)),
        }
    }

    /// How often the container met its limit, since it started.
    pub fn events(&self) -> io::Result<MemoryEvents> {
        let events = self.read("memory.events")?;
        Ok(MemoryEvents {
            reached: value(&events, "max")?,
            killed: value(&events, "oom_kill")?,
        })
    }

    fn read(&self, file: &str) -> io::Result<String> {
        fs::read_to_string(self.directory.join(file))
    }
}

/// The value of `key` in a cgroup file of keys and values, one pair a line, such as
/// `memory.stat`.
pub(crate) fn value(text: &str, key: &str) -> io::Result<u64> {
    let line = text
        .lines()
        .find_map(|line| line.strip_prefix(key)?.strip_prefix(' '))
        .ok_or_else(|| unreadable(key, "nothing"))?;
    line.trim().parse().map_err(|_| unreadable(key, line))
}

fn unreadable(what: &str, read: &str) -> io::Error {
    io::Error::new(
        ErrorKind::InvalidData,
        format!("a cgroup's {what} reads {read:?}, not a number of bytes or events"),
    )
}
