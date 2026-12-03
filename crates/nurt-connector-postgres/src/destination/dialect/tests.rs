use nurt_connector::sqlgen::{SqlDialect as _, SqlPlanner, SqlValue, Upserts};
use nurt_connector::strategy;
use nurt_connector::{DecimalType, LogicalType, TimeUnit};
use proptest::prelude::*;

use super::Postgres;
use crate::JsonColumn;

fn dialects() -> [Postgres; 2] {
    [
        Postgres::new(JsonColumn::Jsonb),
        Postgres::new(JsonColumn::Json),
    ]
}

#[test]
fn the_planner_takes_the_dialect() {
    SqlPlanner::try_new(Postgres::default()).expect("a planner for the default dialect");
    for dialect in dialects() {
        SqlPlanner::try_new(dialect).expect("a planner");
    }
    assert_eq!(Postgres::default().json, JsonColumn::Jsonb);
}

#[test]
fn the_dialect_says_how_postgres_writes() {
    let dialect = Postgres::default();
    assert_eq!(dialect.placeholder(1), "$1");
    assert_eq!(dialect.placeholder(65_535), "$65535");
    assert_eq!(dialect.upserts(), Upserts::OnConflict);
    assert!(dialect.transactional_ddl());
    assert_eq!(dialect.max_identifier(), Some(63));
    assert_eq!(dialect.max_params(), 65_535);
    // What the dialect leaves to the planner's defaults.
    assert_eq!(dialect.quote("a\"b"), "\"a\"\"b\"");
    assert_eq!(dialect.folds("MixedCase"), "MixedCase");
    assert_eq!(dialect.lock_clause(), " FOR UPDATE");
    assert_eq!(dialect.values_table(), None);
}

#[test]
fn a_column_is_declared_as_the_table_says() {
    let dialect = Postgres::default();
    let micro = TimeUnit::Microsecond;
    assert_eq!(
        dialect.column_type(&LogicalType::Int8).as_deref(),
        Some("smallint")
    );
    assert_eq!(
        dialect
            .column_type(&LogicalType::Timestamp(micro, None))
            .as_deref(),
        Some("timestamp without time zone")
    );
    assert_eq!(
        dialect.column_type(&LogicalType::Json).as_deref(),
        Some("jsonb")
    );
    assert_eq!(
        Postgres::new(JsonColumn::Json)
            .column_type(&LogicalType::Json)
            .as_deref(),
        Some("json")
    );
    assert_eq!(dialect.column_type(&LogicalType::Null), None);
    let decimal = LogicalType::Decimal(DecimalType::new(12, 3).expect("a decimal"));
    assert_eq!(
        dialect.column_type(&decimal).as_deref(),
        Some("numeric(12,3)")
    );
}

#[test]
fn a_column_holds_what_its_declared_type_holds() {
    let dialect = Postgres::default();
    assert!(dialect.holds("bigint", &LogicalType::Int64));
    assert!(!dialect.holds("integer", &LogicalType::Int64));
    assert!(!dialect.holds("text", &LogicalType::Json));
    assert!(dialect.holds("jsonb", &LogicalType::Json));
}

#[test]
fn a_declared_type_is_read_with_its_parameters() {
    let dialect = Postgres::default();
    assert_eq!(
        dialect.declares("numeric(38,9)").as_deref(),
        Some("numeric(38,9)")
    );
    assert_eq!(dialect.declares("bigint").as_deref(), Some("bigint"));
    // A table made under the other setting keeps its columns.
    assert_eq!(dialect.declares("json").as_deref(), Some("json"));
    assert_eq!(dialect.declares("jsonb").as_deref(), Some("jsonb"));
    assert_eq!(dialect.declares("numeric"), None);
    assert_eq!(dialect.declares("text[]"), None);
    assert_eq!(dialect.declares("bigint; DROP TABLE a"), None);
}

proptest! {
    #[test]
    fn a_declared_type_reads_back(logical in strategy::logical_type(), json in prop_oneof![
        Just(JsonColumn::Jsonb),
        Just(JsonColumn::Json),
    ]) {
        let dialect = Postgres::new(json);
        if let Some(declared) = dialect.column_type(&logical) {
            prop_assert_eq!(dialect.declares(&declared), Some(declared.clone()));
            prop_assert!(dialect.holds(&declared, &logical));
        } else {
            prop_assert!(!matches!(
                logical,
                LogicalType::Bool
                    | LogicalType::Int8
                    | LogicalType::Int16
                    | LogicalType::Int32
                    | LogicalType::Int64
                    | LogicalType::Float32
                    | LogicalType::Float64
                    | LogicalType::Decimal(_)
                    | LogicalType::Utf8
                    | LogicalType::Binary
                    | LogicalType::Date
                    | LogicalType::Uuid
                    | LogicalType::Json
            ));
        }
    }
}

#[test]
fn only_exact_widenings_are_planned() {
    let dialect = Postgres::default();
    let widen = |declared: &str| dialect.widen("\"t\"", "\"c\"", declared);
    let to = |declared: &str| {
        Some(format!(
            "ALTER TABLE \"t\" ALTER COLUMN \"c\" TYPE {declared}"
        ))
    };
    for target in [
        "integer",
        "bigint",
        "double precision",
        "numeric(10,2)",
        "numeric(76,76)",
        "numeric(1,0)",
    ] {
        assert_eq!(widen(target), to(target), "{target}");
    }
    for target in [
        // Nothing widens to these.
        "smallint",
        "real",
        "boolean",
        "text",
        "bytea",
        "date",
        "time without time zone",
        "timestamp without time zone",
        "timestamp with time zone",
        "uuid",
        "json",
        "jsonb",
        // Not a rendering of the dialect's: never written into a statement.
        "",
        "INTEGER",
        "numeric",
        "numeric(10)",
        "numeric(10, 2)",
        "numeric(77,0)",
        "bigint; DROP TABLE \"t\"",
        "bigint USING c::bigint",
        "text[]",
    ] {
        assert_eq!(widen(target), None, "{target}");
    }
}

#[test]
fn a_name_under_pg_is_reserved() {
    let dialect = Postgres::default();
    for name in ["pg_", "pg_x", "pg_catalog", "PG_x", "Pg_x", "pG_X", "pg_é"] {
        assert!(dialect.reserves_table(name), "{name}");
    }
    for name in [
        "", "p", "pg", "pgx", "pg-x", "xpg_", "_pg_x", "public", "Pé_", "é", "éé", "ünï", "a_pg_",
    ] {
        assert!(!dialect.reserves_table(name), "{name}");
    }
}

/// What a statement says of the catalog: every catalog object is schema-qualified, and no name it
/// was asked about is in its text.
fn assert_carries_no_chosen_text(sql: &str, name: &str) {
    assert!(!sql.contains(name), "{sql} carries {name}");
    // Each use of a name that begins `pg_` is the schema itself or comes right after it.
    for (at, _) in sql.match_indices("pg_") {
        let schema = sql[at..].starts_with("pg_catalog.");
        let qualified = sql[..at].ends_with("pg_catalog.");
        assert!(
            schema || qualified,
            "a catalog object is not qualified in {sql}"
        );
    }
}

#[test]
fn the_catalog_queries_bind_names_and_qualify_every_object() {
    let dialect = Postgres::default();
    for name in ["orders", "a\"b", "x'; DROP TABLE y; --", "ünï"] {
        let columns = dialect.columns(name);
        assert_eq!(columns.params, [SqlValue::Text(name.to_owned())]);
        assert_carries_no_chosen_text(&columns.sql, name);
        let resolves = dialect.resolves(name);
        assert_eq!(resolves.params, [SqlValue::Text(name.to_owned())]);
        assert_carries_no_chosen_text(&resolves.sql, name);
        for sql in [&columns.sql, &resolves.sql] {
            assert!(sql.contains("$1"), "{sql}");
            assert!(!sql.contains("$2"), "{sql}");
        }
    }
}
