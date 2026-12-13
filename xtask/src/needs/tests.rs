use serde_json::{Value, json};

use super::{Floors, Needs, Platform, Properties};

fn declared(table: &Value) -> anyhow::Result<Needs> {
    Needs::from_metadata("nurt-connector-alpha", &json!({ "nurt": { "ci": table } }))
}

/// `table` with the keys every table must have, where it does not give them itself.
fn complete(table: &Value) -> Value {
    let mut complete = json!({ "platforms": ["linux"], "sandbox": false });
    for (key, value) in table.as_object().unwrap() {
        complete[key] = value.clone();
    }
    complete
}

fn refusal(table: &Value) -> String {
    format!("{:#}", declared(&complete(table)).unwrap_err())
}

#[test]
fn a_connector_declares_its_server_its_majors_and_each_part() {
    let needs = declared(&json!({
        "platforms": ["macos", "linux"],
        "database": "postgres",
        "majors": ["15", "16", "17"],
        "default-major": "16",
        "sandbox": true,
        "inputs": ["docs/connectors/alpha/"],
        "certify": ["--test", "it", "-E", "test(/^certify::/)"],
        "shipped": ["--test", "it", "-E", "test(/^shipped::/)"],
        "ships": ["nurt-connector-alpha"],
        "surfaces": ["certify"],
        "coverage": { "lines": 97, "branches": 94.5 },
        "mutants": 8,
        "properties": { "server-cases": 1000 },
        "fuzz": ["alpha_decode"],
        "owes": ["cancel:source"],
    }))
    .unwrap();
    assert_eq!(needs.owes, ["cancel:source"]);
    assert_eq!(needs.properties, Some(Properties { server_cases: 1000 }));
    assert_eq!(needs.platforms, [Platform::Linux, Platform::Macos]);
    let server = needs.server.unwrap();
    assert_eq!((server.oldest(), server.newest()), ("15", "17"));
    assert_eq!(server.default, "16");
    assert!(needs.sandbox);
    let floors = Floors {
        lines: 97.0,
        branches: 94.5,
    };
    assert_eq!(needs.coverage, Some(floors));
    assert_eq!(needs.mutants, Some(8));
    assert!(needs.faults.is_none() && needs.soak.is_none());
    assert_eq!(needs.ships, ["nurt-connector-alpha"]);
    assert_eq!(needs.surfaces, ["certify"]);
}

#[test]
fn a_table_says_where_its_tests_run_and_whether_in_the_sandbox() {
    let bare = declared(&json!({ "platforms": ["linux"], "sandbox": false })).unwrap();
    assert_eq!(bare.platforms, [Platform::Linux]);
    assert!(bare.server.is_none() && !bare.sandbox);
    for (table, missing) in [
        (json!({}), "missing field `platforms`"),
        (
            json!({ "platforms": ["linux", "macos"] }),
            "missing field `sandbox`",
        ),
        (json!({ "sandbox": true }), "missing field `platforms`"),
    ] {
        let refusal = format!("{:#}", declared(&table).unwrap_err());
        assert!(refusal.contains(missing), "{table}: {refusal}");
    }
}

#[test]
fn a_package_that_declares_nothing_is_refused() {
    let none = Needs::from_metadata("nurt-connector-alpha", &Value::Null).unwrap_err();
    assert!(
        format!("{none:#}").contains("declares no [package.metadata.nurt.ci]"),
        "{none:#}"
    );
}

#[test]
fn what_does_not_hold_together_is_refused() {
    let cases = [
        (json!({ "platform": ["linux"] }), "unknown field"),
        (json!({ "platforms": ["windows"] }), "unknown variant"),
        (json!({ "platforms": [] }), "names none"),
        (
            json!({ "database": "postgres", "default-major": "18" }),
            "without the `majors`",
        ),
        (
            json!({ "database": "postgres", "majors": ["18"] }),
            "without a `default-major`",
        ),
        (
            json!({ "majors": ["18"], "default-major": "18" }),
            "no `database`",
        ),
        (
            json!({ "database": "Postgres", "majors": ["18"], "default-major": "18" }),
            "not a lower-case word",
        ),
        (
            json!({ "database": "postgres", "majors": ["18", "15"], "default-major": "18" }),
            "oldest first",
        ),
        (
            json!({ "database": "postgres", "majors": ["15", "15"], "default-major": "15" }),
            "oldest first",
        ),
        (
            json!({ "database": "postgres", "majors": ["15", "+16"], "default-major": "15" }),
            "not a number",
        ),
        (
            json!({ "database": "postgres", "majors": ["15", "16"], "default-major": "17" }),
            "not among the `majors`",
        ),
        (
            json!({ "inputs": ["../engine/"] }),
            "not within the repository",
        ),
        (json!({ "inputs": ["/etc/"] }), "not within the repository"),
        (json!({ "certify": [] }), "names no nextest argument"),
        (
            json!({ "soak": ["-E", "test(a)\ntest(b)"] }),
            "more than one line",
        ),
        (json!({ "shipped": ["--test", "it"] }), "no `certify`"),
        (
            json!({ "coverage": { "lines": 101, "branches": 90 } }),
            "outside 0 to 100",
        ),
        (json!({ "coverage": { "lines": 90 } }), "missing field"),
        (json!({ "mutants": 0 }), "no shard"),
        (json!({ "fuzz": ["alpha decode"] }), "no target's name"),
    ];
    for (table, said) in cases {
        let refusal = refusal(&table);
        assert!(refusal.contains(said), "{table}: {refusal}");
        assert!(refusal.contains("nurt-connector-alpha"), "{refusal}");
    }
}

#[test]
fn a_package_s_properties_that_need_a_server_draw_one_case_or_more() {
    for (table, said) in [
        (json!({ "properties": { "server-cases": 0 } }), "draw none"),
        (json!({ "properties": { "cases": 10000 } }), "unknown field"),
    ] {
        let refusal = refusal(&table);
        assert!(refusal.contains(said), "{table}: {refusal}");
    }
}

#[test]
fn what_ships_is_declared_with_its_check_and_names_its_binaries() {
    let shipped = |table: Value| {
        let mut table = complete(&table);
        table["certify"] = json!(["--test", "it"]);
        table
    };
    let cases = [
        (
            shipped(json!({ "shipped": ["--test", "it"] })),
            "names no binary",
        ),
        (shipped(json!({ "ships": ["alpha"] })), "not declared"),
        (shipped(json!({ "surfaces": ["certify"] })), "not declared"),
        (
            shipped(json!({
                "shipped": ["--test", "it"],
                "ships": ["alpha"],
                "surfaces": ["test connectors"],
            })),
            "no name",
        ),
    ];
    for (table, said) in cases {
        let refusal = refusal(&table);
        assert!(refusal.contains(said), "{table}: {refusal}");
    }
}
