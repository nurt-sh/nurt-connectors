//! Each role's guide lists, in its Errors table, every code that reaches the role's user, and no
//! other: the codes the role's modules give, their own and the SDK's they give themselves, and
//! those the parts of the SDK the role uses give on its behalf; and it marks a code `(SDK)` where
//! the SDK names it.
//!
//! A module's own code is a `&str` constant whose doc begins `The code`, as each of the SDK's
//! begins. The SDK's codes a module gives itself are those it names, by their constants under
//! `codes::`, or makes with one of the SDK's constructors that code what they make, of the codes
//! a connector gives itself. Neither role names the parts that give the protocol's, the host's
//! and certification's codes, `Serve`, `Host` and `Certify`: those are the same for every
//! connector, the engine's to list, and a guide's table leaves them out.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use nurt_connector::codes::{self, By, Code};

/// A role of the crate's, as its guide is held to the codes that reach its user.
struct Role {
    /// Its guide, from the crate's directory.
    guide: &'static str,
    /// The modules of `src` its code is in, each its file and every file beneath it.
    modules: &'static [&'static str],
    /// The parts of the SDK it uses, each of which gives codes on its behalf.
    parts: &'static [By],
    /// The codes its modules give that never reach its user, each with why: a module it shares
    /// with the other role gives them to that role alone.
    never: &'static [(&'static str, &'static str)],
}

/// The destination: its own module, the configuration and the connection it shares with the
/// source, and the encoding of the values it writes.
///
/// The SDK parses its configuration, the `sqlgen` feature's planner makes its statements, and it
/// answers each commit with a `Fence`; it merges rows in Postgres, never with the `merge` feature.
const DESTINATION: Role = Role {
    guide: "../../docs/connectors/postgres/destination.md",
    modules: &["destination", "config", "connect", "types/encode"],
    parts: &[By::Config, By::Sqlgen, By::Fence],
    never: &[(
        "view_writes",
        "a write refused in a read-only transaction, which only the source's statements run in",
    )],
};

/// The source: its own module, the configuration and the connection it shares with the
/// destination, and the decoding and reading of the values it reads.
///
/// The SDK parses its configuration and adapts it, decoding the cursors it resumes from, finding
/// the streams a call names, answering barriers and sending its batches; it pushes Arrow batches,
/// neither rows as JSON nor change batches.
const SOURCE: Role = Role {
    guide: "../../docs/connectors/postgres/source.md",
    modules: &["source", "config", "connect", "types/decode", "types/read"],
    parts: &[By::Config, By::Source],
    never: &[
        (
            codes::SERVER_READ_ONLY,
            "a write the server refuses, and the source writes nothing",
        ),
        (
            codes::STATEMENT_STALE,
            "a statement a connection kept prepared, and the source keeps none",
        ),
        (
            "table_has_dependents",
            "a drop the server refuses, and the source drops nothing",
        ),
    ],
};

/// The files of `src` that give a code and are neither role's, each with why no user meets it.
const UNREACHED: [(&str, &str); 2] = [
    (
        "bench.rs",
        "what the benches reach, built with the `bench` feature alone",
    ),
    (
        "fuzzing.rs",
        "what the fuzz targets reach, built with the `fuzzing` feature alone, which names the \
         codes a target holds the source's refusals to",
    ),
];

/// The SDK's constructors that give what they make a code, by the code each gives: a module that
/// calls one gives the code, though it names it nowhere.
const CODING: [(&str, &str); 7] = [
    ("exceeds", codes::LIMIT_EXCEEDED),
    ("config_exceeds", codes::LIMIT_EXCEEDED),
    ("stream_name_invalid", codes::STREAM_NAME_INVALID),
    ("partition_id_invalid", codes::PARTITION_ID_INVALID),
    ("table_owned", codes::TABLE_OWNED),
    ("cursor_unissued", codes::CURSOR_UNISSUED),
    ("retention_lost", codes::RETENTION_LOST),
];

/// The header row of a guide's Errors table.
const ERRORS: &str = "| Code | Kind | What it means | What to do |";

/// Every file of the crate's `src` but its tests, by its path from `src`, with its text.
fn sources() -> BTreeMap<String, String> {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = BTreeMap::new();
    let mut directories = vec![src.clone()];
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(&directory).expect("a directory of src reads") {
            let path = entry.expect("an entry of src reads").path();
            let name = path.file_name().and_then(|name| name.to_str());
            if path.is_dir() {
                if name != Some("tests") {
                    directories.push(path);
                }
            } else if path.extension().is_some_and(|extension| extension == "rs")
                && name != Some("tests.rs")
            {
                let shown = path.strip_prefix(&src).expect("a file beneath src");
                let text = fs::read_to_string(&path).expect("a file of src reads");
                files.insert(shown.to_string_lossy().into_owned(), text);
            }
        }
    }
    files
}

/// Whether the file at `path`, from `src`, is of `module`: its file, or a file beneath it.
fn within(path: &str, module: &str) -> bool {
    path.strip_suffix(".rs") == Some(module) || path.starts_with(&format!("{module}/"))
}

/// The codes `text` holds of its own: each `&str` constant whose doc begins `The code`.
fn own(text: &str) -> Vec<String> {
    let mut found = Vec::new();
    let (mut in_doc, mut coded) = (false, false);
    for line in text.lines().map(str::trim) {
        if let Some(doc) = line.strip_prefix("///") {
            if !in_doc {
                coded = doc.trim_start().starts_with("The code");
            }
            in_doc = true;
            continue;
        }
        if in_doc && line.starts_with("#[") {
            continue;
        }
        if coded && line.contains("const ") && line.contains(": &str = \"") {
            found.extend(line.split('"').nth(1).map(str::to_owned));
        }
        (in_doc, coded) = (false, false);
    }
    found
}

/// The SDK's codes `text` names, by their constants under `codes::`, alone or in its braces, or
/// makes with one of [`CODING`].
fn named(text: &str) -> Vec<&'static Code> {
    let mut constants = BTreeSet::new();
    for (at, _) in text.match_indices("codes::") {
        let rest = &text[at + "codes::".len()..];
        if let Some(braced) = rest.strip_prefix('{') {
            let braced = &braced[..braced.find('}').unwrap_or(braced.len())];
            constants.extend(braced.split(',').map(str::trim));
        } else {
            let constant = |c: char| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_';
            let end = rest.find(|c: char| !constant(c)).unwrap_or(rest.len());
            constants.insert(&rest[..end]);
        }
    }
    let made = |code: &Code| {
        CODING.iter().any(|(constructor, coded)| {
            *coded == code.text() && text.contains(&format!("ConnectorError::{constructor}("))
        })
    };
    codes::ALL
        .iter()
        .filter(|code| constants.contains(code.text().to_ascii_uppercase().as_str()) || made(code))
        .collect()
}

/// The codes `text` gives: its own, and the SDK's it names that a connector gives itself.
fn gives(text: &str) -> BTreeSet<String> {
    let mut given: BTreeSet<String> = own(text).into_iter().collect();
    let itself = named(text)
        .into_iter()
        .filter(|code| code.by().contains(&By::Connector));
    given.extend(itself.map(|code| code.text().to_owned()));
    given
}

/// The codes that reach `role`'s user: those its modules give, and those the parts of the SDK it
/// uses give on its behalf, but the codes it never gives.
fn reaching(role: &Role) -> BTreeSet<String> {
    let mut reaching = BTreeSet::new();
    for (path, text) in sources() {
        if role.modules.iter().any(|module| within(&path, module)) {
            reaching.extend(gives(&text));
        }
    }
    reaching.extend(codes::given_by(role.parts).map(|code| code.text().to_owned()));
    for (code, why) in role.never {
        assert!(
            reaching.remove(*code),
            "{code} is said never to reach the user, as {why}, and nothing gives it"
        );
    }
    reaching
}

/// Each code the Errors table of the guide `text` lists, and whether its row marks it the SDK's;
/// a row of no code, `None`, left out.
fn listed(text: &str) -> Vec<(String, bool)> {
    let rows = text
        .lines()
        .skip_while(|line| *line != ERRORS)
        .skip(2)
        .take_while(|line| line.starts_with('|'));
    let mut listed = Vec::new();
    for row in rows {
        let cell = row.split('|').nth(1).map_or("", str::trim);
        let (code, sdk) = match cell.strip_suffix("(SDK)") {
            Some(code) => (code.trim_end(), true),
            None => (cell, false),
        };
        let code = code.trim_matches('`');
        if code != "None" {
            listed.push((code.to_owned(), sdk));
        }
    }
    listed
}

/// Holds `role`'s guide to the codes that reach its user, both ways, each code in one row, and to
/// the SDK's codes in its marks.
fn held(role: &Role) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(role.guide);
    let text = fs::read_to_string(&path).expect("the role's guide reads");
    let place = path.display();
    let listed = listed(&text);
    assert!(!listed.is_empty(), "{place} has no Errors table");
    let mut rows = BTreeSet::new();
    let twice: Vec<&str> = listed
        .iter()
        .filter(|(code, _)| !rows.insert(code.as_str()))
        .map(|(code, _)| code.as_str())
        .collect();
    assert!(
        twice.is_empty(),
        "{place} lists these in more than one row: {twice:?}"
    );
    let reaching = reaching(role);
    let missing: Vec<&String> = reaching
        .iter()
        .filter(|code| !rows.contains(code.as_str()))
        .collect();
    let given_by_nothing: Vec<&&str> = rows
        .iter()
        .filter(|code| !reaching.contains(**code))
        .collect();
    let sdk = |code: &str| codes::ALL.iter().any(|listed| listed.text() == code);
    let marked_otherwise: Vec<&str> = listed
        .iter()
        .filter(|(code, marked)| *marked != sdk(code))
        .map(|(code, _)| code.as_str())
        .collect();
    assert!(
        missing.is_empty() && given_by_nothing.is_empty() && marked_otherwise.is_empty(),
        "{place}: the Errors table lacks {missing:?}, lists {given_by_nothing:?}, which nothing \
         gives, and marks {marked_otherwise:?} otherwise than the SDK names them"
    );
}

#[test]
fn the_destination_s_guide_lists_every_code_that_reaches_its_user() {
    held(&DESTINATION);
}

#[test]
fn the_source_s_guide_lists_every_code_that_reaches_its_user() {
    held(&SOURCE);
}

/// Each file of `src` that gives a code is of a role's modules, or is one of [`UNREACHED`], so no
/// code escapes both guides; and none gives a code as a literal, which no scan reads.
#[test]
fn every_file_that_gives_a_code_is_a_role_s() {
    let roles = [&DESTINATION, &SOURCE];
    for (path, text) in sources() {
        assert!(
            !text.contains(".with_code(\"") && !text.contains(".with_code(Some(\""),
            "{path} gives a code as a literal: name it by a constant"
        );
        let given = gives(&text);
        if given.is_empty() {
            continue;
        }
        let a_role_s = roles
            .iter()
            .any(|role| role.modules.iter().any(|module| within(&path, module)));
        let unreached = UNREACHED.iter().any(|(file, _)| *file == path);
        assert!(
            a_role_s || unreached,
            "{path} gives {given:?} and is no role's: add its module to a role's, or to UNREACHED"
        );
    }
}
