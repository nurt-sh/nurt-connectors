//! The memory limit of a server's container, swap included: its purpose's own, or what
//! `NURT_TEST_POSTGRES_MEMORY` names, with the bytes of its tmpfs on top where it has one.

use std::env::{self, VarError};

use super::{MEMORY_VARIABLE, Purpose};
use crate::postgres::error::SetupError;

/// Bytes: the memory limit of a test's or a certificates' server's container where
/// `NURT_TEST_POSTGRES_MEMORY` is not set, 6 GiB.
///
/// It rests on an estimate, not a measurement: the server of a run holds up to 480 backends,
/// twenty-four tests at once with some twenty each, at 3 to 8 MB each, 1.5 to 4 GB, beside its
/// 128 MB of shared buffers and the page cache of each test's database. The room above that is
/// there because a backend killed at the limit ends every session of the server with it.
const TEST_MEMORY: u64 = 6 << 30;
/// Bytes: the memory limit of a bench server's container where `NURT_TEST_POSTGRES_MEMORY` is not
/// set, 6 GiB: the 1 GB of shared buffers of the bench's settings, `shared_buffers=1GB` in
/// `crate::bench::SETTINGS`, and a load of a million rows beside them.
const BENCH_MEMORY: u64 = 6 << 30;

impl Purpose {
    /// The memory limit of the server's container, in bytes: `asked`, or else its purpose's own,
    /// and its tmpfs's bytes on top where it has one, as the tmpfs's pages count against the
    /// limit.
    pub(super) fn memory(self, asked: Option<u64>) -> Result<u64, SetupError> {
        let limit = asked.unwrap_or(match self {
            Self::Test | Self::Tmpfs { .. } | Self::Certificates => TEST_MEMORY,
            Self::Bench => BENCH_MEMORY,
        });
        match self {
            Self::Tmpfs { bytes } => limit.checked_add(bytes).ok_or(SetupError::MemoryPastTmpfs {
                limit,
                tmpfs: bytes,
            }),
            Self::Test | Self::Certificates | Self::Bench => Ok(limit),
        }
    }
}

/// The memory limit `NURT_TEST_POSTGRES_MEMORY` names for every server's container, in bytes;
/// none where it is not set.
pub(super) fn requested_memory() -> Result<Option<u64>, SetupError> {
    match env::var(MEMORY_VARIABLE) {
        Ok(text) => memory_size(&text).map(Some),
        Err(VarError::NotPresent) => Ok(None),
        Err(VarError::NotUnicode(text)) => Err(SetupError::NotAMemorySize {
            text: text.to_string_lossy().into_owned(),
        }),
    }
}

/// The bytes `text` names: a whole number above zero, its digits ASCII, then `k`, `m` or `g`
/// for kibibytes, mebibytes or gibibytes, as the container runtimes read them.
pub(super) fn memory_size(text: &str) -> Result<u64, SetupError> {
    let refused = || SetupError::NotAMemorySize {
        text: text.to_owned(),
    };
    let units: [(char, u64); 3] = [('k', 1 << 10), ('m', 1 << 20), ('g', 1 << 30)];
    let (digits, unit) = units
        .into_iter()
        .find_map(|(suffix, unit)| text.strip_suffix(suffix).map(|digits| (digits, unit)))
        .ok_or_else(refused)?;
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(refused());
    }
    digits
        .parse::<u64>()
        .ok()
        .and_then(|count| count.checked_mul(unit))
        .filter(|&bytes| bytes > 0)
        .ok_or_else(refused)
}
