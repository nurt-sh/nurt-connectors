//! A read of each way the source reads a table, started from any stored state, never panics and,
//! refusing it, refuses it as `Data`, as a state no read of the table stores, `partition_invalid`
//! or `cursor_invalid`, and quotes no run of 8 characters or more of the partition's id or of a
//! string its cursor holds, in its message or its hint.
//!
//! An input is a partition's id, then a line feed, which no id holds, and its cursor's bytes, the
//! JSON a read checkpoints at; an input of no line feed is an id alone, read from its start. Each
//! is started against every table `Table::ALL` holds, as a read starts before it asks anything of
//! the server: its cursor decoded, the part of the table its id reads, and where the read starts
//! in it (`Part::of` and `Position::starts`). An id or a cursor the SDK refuses before a source is
//! given it is none of the source's to refuse.
//!
//! A run a refusal says counts as quoted where the state holds it, the source does not say it of
//! its own, in its sentences or of the table whatever the state, and the refusal of the state with
//! the run changed does not say it.

#![forbid(unsafe_code)]
#![no_main]

use std::fmt::Display;
use std::sync::OnceLock;

use libfuzzer_sys::fuzz_target;
use nurt_connector_postgres::fuzzing::{
    CURSOR_INVALID, ConnectorErrorKind, PARTITION_INVALID, Table, start,
};
use serde_json::Value;

/// Characters: how long a run of a stored state a refusal may not quote is.
const QUOTED: usize = 8;

/// A stored state, as an input gives it: a partition's id, and its cursor's bytes, where it has
/// one.
#[derive(Clone, Copy)]
struct Stored<'a> {
    id: &'a str,
    cursor: Option<&'a [u8]>,
}

/// The refusal of a read of `table` started from `stored`, as its text shows it: its message, and
/// its hint on a line of its own; none where the read starts, or the SDK refuses the state.
fn refusal(table: Table, stored: Stored<'_>) -> Option<String> {
    let error = start(table, stored.id, stored.cursor)?.err()?;
    Some(shown(&error, error.hint()))
}

/// What a refusal shows: its message, `error`, and its `hint`, which says how to mend it, on a
/// line of its own.
fn shown(error: &impl Display, hint: Option<&str>) -> String {
    match hint {
        Some(hint) => format!("{error}\n{hint}"),
        None => error.to_string(),
    }
}

/// Every string `value` holds, its keys among them.
fn strings<'a>(value: &'a Value, out: &mut Vec<&'a str>) {
    match value {
        Value::String(text) => out.push(text),
        Value::Array(items) => items.iter().for_each(|item| strings(item, out)),
        Value::Object(fields) => {
            for (key, item) in fields {
                out.push(key);
                strings(item, out);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

/// The strings `stored` holds: its partition's id, and every string its cursor holds where the
/// cursor is JSON, or the cursor's text where it is text and not JSON.
fn held(stored: Stored<'_>) -> Vec<String> {
    let mut held = vec![stored.id.to_owned()];
    let Some(bytes) = stored.cursor else {
        return held;
    };
    match serde_json::from_slice::<Value>(bytes) {
        Ok(value) => {
            let mut texts = Vec::new();
            strings(&value, &mut texts);
            held.extend(texts.into_iter().map(str::to_owned));
        }
        Err(_) => held.extend(str::from_utf8(bytes).ok().map(str::to_owned)),
    }
    held
}

/// `run` with each letter and digit the next of its kind and the rest as it is, so it is still the
/// shape of a name, a number or a key's text.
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

/// Whether the refusal of a read of `table` from `stored` says `run` because the state holds it:
/// the refusal of the state with the run in its id and its cursor's text changed, which says
/// whatever the source says in any case, does not say it.
fn follows(table: Table, stored: Stored<'_>, run: &str) -> bool {
    let to = shifted(run);
    if to == run {
        return false;
    }
    let id = stored.id.replace(run, &to);
    let cursor: Option<Vec<u8>> = stored.cursor.map(|bytes| match str::from_utf8(bytes) {
        Ok(text) => text.replace(run, &to).into_bytes(),
        Err(_) => bytes.to_vec(),
    });
    let changed = Stored {
        id: &id,
        cursor: cursor.as_deref(),
    };
    refusal(table, changed).is_none_or(|text| !text.contains(run))
}

/// What the source's refusals of a stored state say in their own words, its sources' text with
/// each line a string literal continues joined to the next: a run of it is no quote of a state,
/// which may repeat it.
fn said() -> &'static str {
    static SAID: OnceLock<String> = OnceLock::new();
    SAID.get_or_init(|| {
        let sources = [
            include_str!("../../../crates/nurt-connector-postgres/src/source/part.rs"),
            include_str!("../../../crates/nurt-connector-postgres/src/source/cursor.rs"),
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

/// What the source says of `table` whatever state a read of it starts from, a run of which a state
/// may repeat, as the tag its own ids carry, and a refusal of the state says all the same.
///
/// It is the source's refusals of states of no read of the table, a partition of no kind, one of
/// each kind under another ordering's tag, and cursors that do not decode, which name the
/// partition it is read in, its columns and their types, and quote nothing of a state.
fn own(table: Table) -> &'static str {
    static OWN: [OnceLock<String>; Table::ALL.len()] =
        [const { OnceLock::new() }; Table::ALL.len()];
    let index = Table::ALL.iter().position(|each| *each == table);
    OWN[index.expect("a table of Table::ALL")].get_or_init(|| {
        let stale = "0000000000000000";
        let ids = [
            "x".to_owned(),
            format!("r:{stale}::"),
            format!("whole:{stale}"),
            format!("cursor:{stale}:at"),
        ];
        let mut said = Vec::new();
        for id in &ids {
            said.extend(refusal(table, Stored { id, cursor: None }));
        }
        for cursor in ["{", "x", "[]"] {
            let stored = Stored {
                id: "x",
                cursor: Some(cursor.as_bytes()),
            };
            said.extend(refusal(table, stored));
        }
        said.join("\n")
    })
}

/// The first run of `QUOTED` characters of `text`, the refusal of a read of `table` from
/// `stored`, that a string of the state holds and `text` says because of it: neither the source's
/// own words, nor what it says of the table, and gone from the refusal of the state with it
/// changed.
fn quoted<'a>(text: &'a str, table: Table, stored: Stored<'_>) -> Option<&'a str> {
    let held = held(stored);
    let starts: Vec<usize> = text.char_indices().map(|(at, _)| at).collect();
    (0..starts.len().saturating_sub(QUOTED - 1)).find_map(|first| {
        let end = starts.get(first + QUOTED).copied().unwrap_or(text.len());
        let run = &text[starts[first]..end];
        let holds = held.iter().any(|string| string.contains(run));
        let owned = said().contains(run) || own(table).contains(run);
        (holds && !owned && follows(table, stored, run)).then_some(run)
    })
}

fuzz_target!(|input: &[u8]| {
    let (id, cursor) = match input.iter().position(|&byte| byte == b'\n') {
        Some(at) => (&input[..at], Some(&input[at + 1..])),
        None => (input, None),
    };
    let Ok(id) = str::from_utf8(id) else {
        return;
    };
    let stored = Stored { id, cursor };
    for table in Table::ALL {
        // What the SDK refuses, it refuses of every table alike.
        let Some(started) = start(table, id, cursor) else {
            return;
        };
        let Err(error) = started else {
            continue;
        };
        assert_eq!(error.kind(), ConnectorErrorKind::Data, "{table:?}: {error}");
        let code = error.code();
        assert!(
            code == Some(PARTITION_INVALID) || code == Some(CURSOR_INVALID),
            "{table:?}: a stored state refused coded {code:?}: {error}"
        );
        let text = shown(&error, error.hint());
        if let Some(run) = quoted(&text, table, stored) {
            panic!("{table:?}: a refusal quotes {run:?}, which the stored state holds: {text}");
        }
    }
});
