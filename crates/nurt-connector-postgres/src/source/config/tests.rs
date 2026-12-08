//! The source's configuration: its defaults, its tables' settings and its refusals.

use nurt_connector::{ConnectorErrorKind, LIMIT_EXCEEDED, LimitExceeded, Limits};
use schemars::schema_for;
use serde_json::{Value, json};

use super::{MAX_BATCH_ROWS, PostgresSourceConfig, TableConfig};

/// The configuration `value` says.
fn config(value: Value) -> PostgresSourceConfig {
    serde_json::from_value(value).expect("a configuration")
}

#[test]
fn the_defaults_read_every_schema_four_at_once() {
    let config = config(json!({"host": "h"}));
    assert_eq!(config.schemas, None);
    assert!(config.tables.is_empty());
    assert_eq!(config.readers.get(), 4);
    assert_eq!(config.batch_rows.get(), 65_536);
    config.checked().expect("the defaults are taken");
    let schema = serde_json::to_value(schema_for!(PostgresSourceConfig)).unwrap();
    let properties = &schema["properties"];
    assert_eq!(properties["readers"]["default"], 4);
    assert_eq!(properties["batch_rows"]["default"], 65_536);
    assert_eq!(properties["batch_rows"]["maximum"], 1_048_576);
    assert_eq!(properties["host"]["type"], json!(["string", "null"]));
}

#[test]
fn the_batch_row_limit_and_the_schema_s_maximum_are_the_engine_s() {
    let engine = Limits::default().batch_rows;
    assert_eq!(u64::from(MAX_BATCH_ROWS), engine);
    let schema = serde_json::to_value(schema_for!(PostgresSourceConfig)).unwrap();
    assert_eq!(schema["properties"]["batch_rows"]["maximum"], engine);
}

#[test]
fn tables_are_set_by_schema_then_table() {
    let config = config(json!({
        "host": "h",
        "schemas": ["public", "Sales"],
        "tables": {
            "public": {
                "orders": {"cursor": "updated_at", "as_text": ["total", "placed"]},
                "a.b": {},
            },
            "Sales": {"Quoted \"Name\"": {"as_text": ["select"]}},
        },
    }));
    assert_eq!(
        config.schemas.as_deref(),
        Some(["public".to_owned(), "Sales".to_owned()].as_slice())
    );
    let public = &config.tables["public"];
    let orders = &public["orders"];
    assert_eq!(orders.cursor.as_deref(), Some("updated_at"));
    assert_eq!(orders.as_text, ["total", "placed"]);
    let dotted: &TableConfig = &public["a.b"];
    assert_eq!((dotted.cursor.as_deref(), dotted.as_text.len()), (None, 0));
    assert_eq!(
        config.tables["Sales"]["Quoted \"Name\""].as_text,
        ["select"]
    );
    for value in [
        json!({"host": "h", "tables": {"public": {"t": {"cursr": "c"}}}}),
        json!({"host": "h", "schema": ["public"]}),
        json!({"host": "h", "tables": {"public": ["t"]}}),
    ] {
        let refused = serde_json::from_value::<PostgresSourceConfig>(value.clone());
        assert!(refused.is_err(), "{value}");
    }
}

#[test]
fn a_dsn_and_fields_together_are_refused() {
    let config = config(json!({
        "dsn": "postgres://u:hunter2@h/d",
        "host": "h",
        "tables": {"public": {"t": {"cursor": "c"}}},
    }));
    let error = config.checked().expect_err("a refusal");
    assert_eq!(error.kind(), ConnectorErrorKind::Config);
    assert_eq!(error.code(), Some("connection_ambiguous"));
    let shown = format!("{error} {error:?}");
    assert!(
        !shown.contains("hunter2") && !shown.contains("postgres://"),
        "{shown}"
    );
}

#[test]
fn batch_rows_past_the_engine_limit_is_refused() {
    let at = config(json!({"host": "h", "batch_rows": MAX_BATCH_ROWS}));
    at.checked().expect("the engine's limit is taken");
    let past = config(json!({"host": "h", "batch_rows": 1_048_577}));
    let error = past.checked().expect_err("past the limit");
    assert_eq!(error.kind(), ConnectorErrorKind::Config);
    assert_eq!(error.code(), Some(LIMIT_EXCEEDED));
    let exceeded = LimitExceeded {
        name: "batch_rows",
        limit: 1_048_576,
        actual: 1_048_577,
    };
    assert_eq!(error.limit(), Some(exceeded), "{error}");
    assert_eq!(
        error.to_string(),
        "batch_rows is 1048577, over the limit of 1048576"
    );
    for value in [
        json!({"host": "h", "batch_rows": 0}),
        json!({"host": "h", "readers": 0}),
    ] {
        let refused = serde_json::from_value::<PostgresSourceConfig>(value.clone());
        assert!(refused.is_err(), "{value}");
    }
}

/// `schemas` lists at least one schema, and none of the system's, which discovery never reads.
#[test]
fn schemas_name_at_least_one_schema_and_none_of_the_systems() {
    let error = config(json!({"host": "h", "schemas": []}))
        .checked()
        .expect_err("no schema");
    assert_eq!(error.kind(), ConnectorErrorKind::Config);
    assert_eq!(error.code(), Some("schemas_empty"), "{error}");
    for system in ["pg_catalog", "pg_toast", "information_schema"] {
        let error = config(json!({"host": "h", "schemas": ["public", system]}))
            .checked()
            .expect_err("a system schema");
        assert_eq!(error.kind(), ConnectorErrorKind::Config);
        assert_eq!(error.code(), Some("schema_reserved"), "{error}");
    }
    for user in ["public", "pg", "PG_catalog", "information_schemas"] {
        config(json!({"host": "h", "schemas": [user]}))
            .checked()
            .unwrap_or_else(|error| panic!("{user}: {error}"));
    }
}

/// A name holds no NUL in Postgres, so one that does is refused before any connection, wherever
/// the configuration names it.
#[test]
fn a_name_holding_a_nul_is_refused() {
    for settings in [
        json!({"schemas": ["a\u{0}b"]}),
        json!({"tables": {"a\u{0}b": {"t": {}}}}),
        json!({"tables": {"public": {"t\u{0}": {}}}}),
        json!({"tables": {"public": {"t": {"cursor": "\u{0}"}}}}),
        json!({"tables": {"public": {"t": {"as_text": ["c", "c\u{0}"]}}}}),
    ] {
        let mut value = json!({"host": "h"});
        value
            .as_object_mut()
            .unwrap()
            .extend(settings.as_object().unwrap().clone());
        let error = config(value).checked().expect_err("a NUL");
        assert_eq!(error.kind(), ConnectorErrorKind::Config, "{settings}");
        assert_eq!(error.code(), Some("name_invalid"), "{settings}");
        assert!(!error.to_string().contains('\u{0}'), "{error}");
    }
}

/// The host, port, database, user and password are parts of a connection string, which `Debug`
/// names none of.
#[test]
fn debug_prints_no_part_of_a_connection_string() {
    let config = config(json!({
        "host": "canary-host", "port": 6543, "database": "canary-database",
        "user": "canary-user", "password": "canary-password",
        "tables": {"public": {"orders": {"cursor": "updated_at"}}},
    }));
    let shown = format!("{config:?}");
    for part in [
        "canary-host",
        "6543",
        "canary-database",
        "canary-user",
        "canary-password",
    ] {
        assert!(!shown.contains(part), "{part} in {shown}");
    }
    assert!(
        shown.contains("ConnectionConfig {") && shown.contains("updated_at"),
        "{shown}"
    );
    let dsn = self::config(json!({"dsn": "postgres://canary-user:canary-password@h/d"}));
    let shown = format!("{dsn:?}");
    assert!(
        !shown.contains("canary") && !shown.contains("postgres://"),
        "{shown}"
    );
}
