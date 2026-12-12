use std::env;
use std::process::Command;

use nurt_connector::ConnectorErrorKind;
use rcgen::generate_simple_self_signed;
use rustls::AlertDescription;
use serde_json::json;

use super::{Cause, Refused, Tls};
use crate::connect::Dialer;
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

#[test]
fn a_ca_the_tls_client_reads_no_certificate_of_is_refused() {
    let pem = generate_simple_self_signed(vec!["localhost".to_owned()])
        .expect("a certificate")
        .cert
        .pem();
    // Each line indented: PEM text still, which the TLS client finds no certificate in.
    let lines: Vec<String> = pem.lines().map(|line| format!("  {line}")).collect();
    let indented = lines.join("\n");
    let config = |ca: &str| -> ConnectionConfig {
        serde_json::from_value(json!({"host": "localhost", "user": "u", "tls": {"ca": ca}}))
            .expect("a configuration")
    };
    Dialer::new(&config(&pem)).expect("a CA the TLS client reads");
    let error = Dialer::new(&config(&indented)).expect_err("a CA of no certificate");
    assert_eq!(error.kind(), ConnectorErrorKind::Config);
    assert_eq!(error.code(), Some("tls_material_invalid"));
    assert_eq!(
        error.to_string(),
        "tls.ca is not usable PEM of the kind it holds"
    );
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
