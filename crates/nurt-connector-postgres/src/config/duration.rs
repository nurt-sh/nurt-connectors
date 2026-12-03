//! Durations as a pipeline document writes them: digits and a unit, `250ms`, `30s`, `5m`.
//!
//! This is a copy of the engine's document grammar, the `span` function and the serde module
//! beside it in the facade, which keeps them private. It goes once the connector SDK exports
//! them; until then this is the one place the grammar is written in this crate.

use std::fmt;
use std::time::Duration;

use schemars::{Schema, SchemaGenerator, json_schema};
use serde::Deserializer;
use serde::de::{self, Unexpected, Visitor};

/// Each unit of a duration and its nanoseconds, largest first.
const SPANS: [(&str, u128); 6] = [
    ("h", 3_600_000_000_000),
    ("m", 60_000_000_000),
    ("s", 1_000_000_000),
    ("ms", 1_000_000),
    ("us", 1_000),
    ("ns", 1),
];

/// The duration `text` says: digits and a unit, `ns` to `h`.
pub(super) fn span(text: &str) -> Option<Duration> {
    let digits = text.len() - text.trim_start_matches(|c: char| c.is_ascii_digit()).len();
    let (digits, unit) = text.split_at(digits);
    let scale = SPANS.iter().find(|(name, _)| *name == unit)?.1;
    let nanos = digits.parse::<u128>().ok()?.checked_mul(scale)?;
    let secs = u64::try_from(nanos / 1_000_000_000).ok()?;
    let rest = u32::try_from(nanos % 1_000_000_000).ok()?;
    Some(Duration::new(secs, rest))
}

/// A duration's schema: digits and a unit.
pub(super) fn schema(_: &mut SchemaGenerator) -> Schema {
    json_schema!({
        "description": "A duration: digits and one of ns, us, ms, s, m, h.",
        "type": "string",
        "pattern": "^[0-9]{1,29}(ns|us|ms|s|m|h)$"
    })
}

/// Reads a duration, never quoting what it refuses.
struct Spanned;

impl Visitor<'_> for Spanned {
    type Value = Duration;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a duration such as 10s")
    }

    fn visit_str<E: de::Error>(self, text: &str) -> Result<Duration, E> {
        span(text).ok_or_else(|| E::invalid_value(Unexpected::Other("text"), &self))
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<Duration, E> {
        Err(E::invalid_type(Unexpected::Other("a boolean"), &self))
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Duration, E> {
        Err(E::invalid_type(Unexpected::Other("an integer"), &self))
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Duration, E> {
        Err(E::invalid_type(Unexpected::Other("an integer"), &self))
    }

    fn visit_i128<E: de::Error>(self, _: i128) -> Result<Duration, E> {
        Err(E::invalid_type(Unexpected::Other("an integer"), &self))
    }

    fn visit_u128<E: de::Error>(self, _: u128) -> Result<Duration, E> {
        Err(E::invalid_type(Unexpected::Other("an integer"), &self))
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Duration, E> {
        Err(E::invalid_type(Unexpected::Other("a fraction"), &self))
    }

    fn visit_bytes<E: de::Error>(self, _: &[u8]) -> Result<Duration, E> {
        Err(E::invalid_type(Unexpected::Other("bytes"), &self))
    }
}

/// A duration a document says, for `#[serde(deserialize_with)]`.
pub(super) fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Duration, D::Error> {
    deserializer.deserialize_any(Spanned)
}
