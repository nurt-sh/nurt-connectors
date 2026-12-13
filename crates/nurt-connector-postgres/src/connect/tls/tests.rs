use std::env;
use std::process::Command;

use nurt_connector::{ConnectorErrorKind, Secret};
use proptest::prelude::*;
use proptest::test_runner::TestRunner;
use rcgen::generate_simple_self_signed;
use rustls::AlertDescription;
use rustls::pki_types::pem::{PemObject, SectionKind};
use serde_json::{Value, json};

use super::{Cause, Refused, Tls, certificates, private_key};
use crate::connect::Dialer;
use crate::tests::properties;
use crate::{ConnectionConfig, TlsConfig, TlsMode};

#[test]
fn a_refusal_says_why() {
    let causes = [
        Cause::Certificate,
        Cause::Alert(AlertDescription::UnknownCA),
        Cause::Protocol,
        Cause::Io,
    ];
    let texts: Vec<String> = causes
        .into_iter()
        .map(|cause| Refused { cause }.to_string())
        .collect();
    for (at, text) in texts.iter().enumerate() {
        assert!(!text.is_empty());
        assert!(!texts[..at].contains(text), "{text}");
    }
}

/// A CA the TLS client reads no certificate of, as one whose lines are each indented, is refused
/// by the configuration's check, which reads it as the dial does, before any dial.
#[test]
fn a_ca_the_tls_client_reads_no_certificate_of_is_refused() {
    let pem = generate_simple_self_signed(vec!["localhost".to_owned()])
        .expect("a certificate")
        .cert
        .pem();
    let lines: Vec<String> = pem.lines().map(|line| format!("  {line}")).collect();
    let indented = lines.join("\n");
    assert_eq!(certificates(&indented), Some(Vec::new()));
    let config = |ca: &str| -> ConnectionConfig {
        serde_json::from_value(json!({"host": "localhost", "user": "u", "tls": {"ca": ca}}))
            .expect("a configuration")
    };
    Dialer::new(&config(&pem)).expect("a CA the TLS client reads");
    let checked = config(&indented).resolved().err();
    let dialed = Dialer::new(&config(&indented)).err();
    for error in [checked, dialed].map(|refused| refused.expect("a CA of no certificate refused")) {
        assert_eq!(error.kind(), ConnectorErrorKind::Config);
        assert_eq!(error.code(), Some("tls_material_invalid"));
        assert_eq!(
            error.to_string(),
            "tls.ca is not PEM text of the kind it holds"
        );
    }
}

/// What marks the process [`a_system_with_no_roots_checks_no_server`] starts of its own test
/// binary, whose environment names an empty file as the system's roots.
const ROOTLESS: &str = "NURT_POSTGRES_TEST_ROOTLESS";

#[test]
fn a_system_with_no_roots_checks_no_server() {
    if env::var_os(ROOTLESS).is_some() {
        for mode in [TlsMode::VerifyFull, TlsMode::VerifyCa] {
            let tls = TlsConfig {
                mode,
                ..TlsConfig::default()
            };
            let error = Tls::new(&tls).expect_err("no root to check the server with");
            assert_eq!(error.kind(), ConnectorErrorKind::Config, "{mode:?}");
            assert_eq!(error.code(), Some("tls_material_invalid"), "{mode:?}");
            assert_eq!(
                error.to_string(),
                "tls.ca is not set and the system holds no trusted roots to check the server with"
            );
        }
        // `require` checks no certificate, so it needs no root.
        let require = TlsConfig {
            mode: TlsMode::Require,
            ..TlsConfig::default()
        };
        Tls::new(&require).expect("a client that trusts any certificate");
        return;
    }
    // The system's roots are found through the environment, which only a process of its own can
    // be given: this test, run again in one.
    let (_, path) = module_path!().split_once("::").expect("a crate's module");
    let name = format!("{path}::a_system_with_no_roots_checks_no_server");
    let output = Command::new(env::current_exe().expect("the test binary"))
        .args(["--exact", &name, "--nocapture"])
        .env(ROOTLESS, "1")
        .env("SSL_CERT_FILE", "/dev/null")
        .env_remove("SSL_CERT_DIR")
        .output()
        .expect("the test binary runs");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
}

/// The kinds of block the dial reads as a key.
const KEYS: [SectionKind; 3] = [
    SectionKind::PrivateKey,
    SectionKind::RsaPrivateKey,
    SectionKind::EcPrivateKey,
];

/// Real TLS material, as rcgen writes it, and texts of it as a CA bundle and `openssl` write them:
/// a certificate; two, each after a label; a key; the key under labels of keys the dial reads and
/// of one it does not; the key after its curve's parameters, or after its bag's attributes; a
/// certificate before its key; and a line of text alone.
fn materials() -> Vec<String> {
    let made = generate_simple_self_signed(vec!["localhost".to_owned()]).expect("a certificate");
    let other = generate_simple_self_signed(vec!["other".to_owned()]).expect("a certificate");
    let (certificate, key) = (made.cert.pem(), made.signing_key.serialize_pem());
    let labelled = |label: &str| key.replace("PRIVATE KEY", label);
    vec![
        certificate.clone(),
        format!("# localhost\n{certificate}# other\n{}", other.cert.pem()),
        key.clone(),
        labelled("EC PRIVATE KEY"),
        labelled("RSA PRIVATE KEY"),
        labelled("ENCRYPTED PRIVATE KEY"),
        format!(
            "-----BEGIN EC PARAMETERS-----\nBggqhkjOPQMBBw==\n-----END EC PARAMETERS-----\n{}",
            labelled("EC PRIVATE KEY")
        ),
        format!("Bag Attributes\n    localKeyID: 01 00 00 00\n{key}"),
        format!("{certificate}{key}"),
        "subject=CN = localhost\n".to_owned(),
    ]
}

/// An edit of a text of material, at a place along its characters or its lines: `place` of every
/// `u16` along them.
#[derive(Clone, Copy, Debug)]
enum Edit {
    /// A character put in.
    Insert(u16, char),
    /// A character taken out.
    Remove(u16),
    /// A character put in place of another.
    Replace(u16, char),
    /// White space put before a line.
    Indent(u16, char),
    /// White space put after a line.
    Trail(u16, char),
    /// A line taken out.
    Omit(u16),
    /// A line given twice.
    Twice(u16),
    /// Every line ended by a carriage return and a line feed, or by a carriage return alone.
    Endings(bool),
}

/// An edit that turns on PEM's lines: of a dash, a pad, white space of ASCII and past it, a
/// character of base64 or of none, or the ends of lines.
fn edit() -> impl Strategy<Value = Edit> {
    let character = prop::sample::select(vec![
        '-', '=', ' ', '\t', '\n', '\r', '\u{b}', '\u{c}', '\u{a0}', '\u{85}', 'A', '/', '+', '!',
        '#', ':',
    ]);
    let space = prop::sample::select(vec![
        ' ', '\t', '\u{b}', '\u{c}', '\r', '\u{a0}', '\u{85}', '\u{3000}',
    ]);
    prop_oneof![
        (any::<u16>(), character.clone())
            .prop_map(|(place, character)| Edit::Insert(place, character)),
        any::<u16>().prop_map(Edit::Remove),
        (any::<u16>(), character).prop_map(|(place, character)| Edit::Replace(place, character)),
        (any::<u16>(), space.clone()).prop_map(|(place, space)| Edit::Indent(place, space)),
        (any::<u16>(), space).prop_map(|(place, space)| Edit::Trail(place, space)),
        any::<u16>().prop_map(Edit::Omit),
        any::<u16>().prop_map(Edit::Twice),
        any::<bool>().prop_map(Edit::Endings),
    ]
}

/// The index `place` stands for among `count` things: `place` of every `u16` along them.
fn at(place: u16, count: usize) -> usize {
    usize::from(place) * count / (usize::from(u16::MAX) + 1)
}

/// `text` after `edits`, in turn.
fn edited(text: &str, edits: &[Edit]) -> String {
    let mut text = text.to_owned();
    for edit in edits {
        let mut characters: Vec<char> = text.chars().collect();
        let mut lines: Vec<String> = text.split('\n').map(ToOwned::to_owned).collect();
        let count = characters.len();
        text = match *edit {
            Edit::Insert(place, character) => {
                characters.insert(at(place, count + 1), character);
                characters.into_iter().collect()
            }
            Edit::Remove(place) if count > 0 => {
                characters.remove(at(place, count));
                characters.into_iter().collect()
            }
            Edit::Replace(place, character) if count > 0 => {
                characters[at(place, count)] = character;
                characters.into_iter().collect()
            }
            Edit::Remove(_) | Edit::Replace(..) => text,
            Edit::Indent(place, space) => {
                let line = at(place, lines.len());
                lines[line].insert(0, space);
                lines.join("\n")
            }
            Edit::Trail(place, space) => {
                let line = at(place, lines.len());
                lines[line].push(space);
                lines.join("\n")
            }
            Edit::Omit(place) => {
                lines.remove(at(place, lines.len()));
                lines.join("\n")
            }
            Edit::Twice(place) => {
                let line = at(place, lines.len());
                lines.insert(line, lines[line].clone());
                lines.join("\n")
            }
            Edit::Endings(feed) => text.replace('\n', if feed { "\r\n" } else { "\r" }),
        };
    }
    text
}

/// Whether the configuration's check takes `tls` as a server's TLS.
fn checked(tls: &Value) -> bool {
    serde_json::from_value::<ConnectionConfig>(json!({ "host": "localhost", "tls": tls }))
        .expect("a configuration")
        .resolved()
        .is_ok()
}

/// Whether the reader the dial's readers are of reads every block of `text`, one at least, each
/// of `kinds` and of bytes.
fn reads_every(text: &str, kinds: &[SectionKind]) -> bool {
    let blocks: Option<Vec<(SectionKind, Vec<u8>)>> =
        <(SectionKind, Vec<u8>)>::pem_slice_iter(text.as_bytes())
            .collect::<Result<_, _>>()
            .ok();
    blocks.is_some_and(|blocks| {
        !blocks.is_empty()
            && blocks
                .iter()
                .all(|(kind, bytes)| kinds.contains(kind) && !bytes.is_empty())
    })
}

/// What the configuration's check takes as TLS material is what the dial reads of it, both ways:
/// where the check takes a text, the dial reads certificates from it, or a key, each of bytes; and
/// where the reader the dial's readers are of reads every block of a text, one at least, each of
/// the field's kinds and of bytes, the check takes it.
///
/// Each text is real material after up to three edits that turn on PEM's lines, and none is
/// printed: a failure names its material by its place among [`materials`], and its edits.
#[test]
fn the_check_takes_the_tls_material_the_dial_reads() {
    let materials = materials();
    let drawn = (0..materials.len(), prop::collection::vec(edit(), 0..4));
    TestRunner::new(properties(512))
        .run(&drawn, |(base, edits)| {
            let text = edited(&materials[base], &edits);
            let every = |kinds: &[SectionKind]| reads_every(&text, kinds);
            let ca = checked(&json!({ "ca": text }));
            if ca {
                let read = certificates(&text).unwrap_or_default();
                prop_assert!(
                    !read.is_empty() && read.iter().all(|certificate| !certificate.is_empty()),
                    "the check takes material {} after {:?} as tls.ca, of which the dial reads \
                     no certificate",
                    base,
                    edits
                );
            }
            prop_assert!(
                ca || !every(&[SectionKind::Certificate]),
                "the dial reads material {} after {:?} as certificates, which the check refuses \
                 as tls.ca",
                base,
                edits
            );
            let key = checked(&json!({ "client_cert": materials[0], "client_key": text }));
            if key {
                let read = private_key(&Secret::new(text.clone()));
                prop_assert!(
                    read.is_some_and(|key| !key.secret_der().is_empty()),
                    "the check takes material {} after {:?} as tls.client_key, of which the dial \
                     reads no key",
                    base,
                    edits
                );
            }
            prop_assert!(
                key || !every(&KEYS),
                "the dial reads material {} after {:?} as keys, which the check refuses as \
                 tls.client_key",
                base,
                edits
            );
            Ok(())
        })
        .unwrap_or_else(|failure| panic!("{failure}"));
}
