//! Resolving any JSON as the connection's configuration, or as the source's, never panics and,
//! refusing it, quotes no run of 8 characters or more of any string the configuration holds, in
//! its message or its hint.

#![forbid(unsafe_code)]
#![no_main]

use std::fmt::Display;
use std::sync::OnceLock;

use libfuzzer_sys::fuzz_target;
use nurt_connector_postgres::fuzzing::{resolve, resolve_source};
use nurt_connector_postgres::{ConnectionConfig, PostgresSourceConfig};
use serde_json::Value;

/// Characters: how long a run of a value an error may not quote is.
const QUOTED: usize = 8;

/// How JSON is read as one kind of configuration and resolved: the refusal's text, where the
/// JSON is that configuration and resolving it refuses it.
type Refusal = fn(&Value) -> Option<String>;

/// The refusal of `value` read as the connection's configuration.
fn connection(value: &Value) -> Option<String> {
    let config = serde_json::from_value::<ConnectionConfig>(value.clone()).ok()?;
    resolve(&config)
        .err()
        .map(|error| shown(&error, error.hint()))
}

/// The refusal of `value` read as the source's configuration.
fn source(value: &Value) -> Option<String> {
    let config = serde_json::from_value::<PostgresSourceConfig>(value.clone()).ok()?;
    resolve_source(&config)
        .err()
        .map(|error| shown(&error, error.hint()))
}

/// What a refusal shows: its message, `error`, and its `hint`, which says how to mend it, on a
/// line of its own.
fn shown(error: &impl Display, hint: Option<&str>) -> String {
    match hint {
        Some(hint) => format!("{error}\n{hint}"),
        None => error.to_string(),
    }
}

/// Every string `value` holds as a value, not as a key.
fn strings<'a>(value: &'a Value, out: &mut Vec<&'a str>) {
    match value {
        Value::String(text) => out.push(text),
        Value::Array(items) => items.iter().for_each(|item| strings(item, out)),
        Value::Object(fields) => fields.values().for_each(|item| strings(item, out)),
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

/// What the configuration's code says in its refusals, its sources' text with each line a string
/// literal continues joined to the next: a run of it is the message's own words, which a value
/// may repeat, as `postgres://` in a dsn, and no error quoting that value.
fn said() -> &'static str {
    static SAID: OnceLock<String> = OnceLock::new();
    SAID.get_or_init(|| {
        let sources = [
            include_str!("../../../crates/nurt-connector-postgres/src/config.rs"),
            include_str!("../../../crates/nurt-connector-postgres/src/config/login.rs"),
            include_str!("../../../crates/nurt-connector-postgres/src/config/tls.rs"),
            include_str!("../../../crates/nurt-connector-postgres/src/source/config.rs"),
        ];
        let mut said = String::new();
        for source in sources {
            for line in source.lines() {
                let line = line.trim();
                said.push_str(line.strip_suffix('\\').unwrap_or(line));
                if !line.ends_with('\\') {
                    said.push('\n');
                }
            }
        }
        said
    })
}

/// `run` with each letter and digit the next of its kind and the rest as it is, so it is still the
/// shape of a name, a number or a scheme.
fn shifted(run: &str) -> String {
    run.chars()
        .map(|character| match character {
            'z' => 'a',
            'Z' => 'A',
            '9' => '0',
            letter if letter.is_ascii_alphanumeric() => char::from(letter as u8 + 1),
            other => other,
        })
        .collect()
}

/// `value` with `run` in each string of it written as `shifted`.
fn rewritten(value: &Value, run: &str, to: &str) -> Value {
    match value {
        Value::String(text) => Value::String(text.replace(run, to)),
        Value::Array(items) => {
            Value::Array(items.iter().map(|item| rewritten(item, run, to)).collect())
        }
        Value::Object(fields) => Value::Object(
            fields
                .iter()
                .map(|(key, item)| (key.clone(), rewritten(item, run, to)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// Whether the refusal of `value` says `run` because a string holds it: it is not one of the
/// code's own words (`said`), and the refusal of the value with the run changed, which says
/// whatever the code says in any case, does not say it.
fn follows(value: &Value, run: &str, refusal: Refusal) -> bool {
    let to = shifted(run);
    if said().contains(run) || to == run {
        return false;
    }
    refusal(&rewritten(value, run, &to)).is_none_or(|text| !text.contains(run))
}

/// The first run of `QUOTED` characters of `text`, the refusal of `value`, that a string of
/// `value` holds and `text` says because of it.
fn quoted<'a>(text: &'a str, value: &Value, refusal: Refusal) -> Option<&'a str> {
    let mut values = Vec::new();
    strings(value, &mut values);
    let starts: Vec<usize> = text.char_indices().map(|(at, _)| at).collect();
    (0..starts.len().saturating_sub(QUOTED - 1)).find_map(|first| {
        let end = starts.get(first + QUOTED).copied().unwrap_or(text.len());
        let run = &text[starts[first]..end];
        (values.iter().any(|held| held.contains(run)) && follows(value, run, refusal))
            .then_some(run)
    })
}

fuzz_target!(|input: &[u8]| {
    let Ok(value) = serde_json::from_slice::<Value>(input) else {
        return;
    };
    let refusals: [Refusal; 2] = [connection, source];
    for refusal in refusals {
        // The text an error shows: its Debug form names its own fields, which a value may repeat.
        let Some(text) = refusal(&value) else {
            continue;
        };
        if let Some(run) = quoted(&text, &value, refusal) {
            panic!("an error quotes {run:?}, which the configuration holds: {text}");
        }
    }
});
