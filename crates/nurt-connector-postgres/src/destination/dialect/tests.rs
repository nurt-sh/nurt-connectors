mod server;

use nurt_connector::sqlgen::{
    Column, Owned, SqlDialect as _, SqlPlanner, SqlValue, Statement, Upserts, ValueAt,
};
use nurt_connector::strategy;
use nurt_connector::{
    DecimalType, Field, LogicalType, PipelineId, SchemaVersion, TableChange, TablePath, TableRef,
    TableSchema, TimeUnit,
};
use proptest::prelude::*;

use super::{CURRENT_SCHEMA, Postgres};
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
    assert_eq!(dialect.max_columns(), 1_664);
    assert_eq!(dialect.value_at(), ValueAt::NthValue);
    // What the dialect leaves to the planner's defaults.
    assert_eq!(dialect.max_windows(), Some(64));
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
fn a_column_holds_every_value_that_fits_it() {
    let decimal = |precision, scale| {
        LogicalType::Decimal(DecimalType::new(precision, scale).expect("a decimal"))
    };
    let dialect = Postgres::default();
    let holds = [
        ("bigint", LogicalType::Int8),
        ("bigint", LogicalType::Int16),
        ("bigint", LogicalType::Int32),
        ("integer", LogicalType::Int16),
        ("integer", LogicalType::Int32),
        ("smallint", LogicalType::Int8),
        ("double precision", LogicalType::Float32),
        ("numeric(12,4)", decimal(10, 2)),
        ("numeric(12,4)", decimal(8, 4)),
        ("json", LogicalType::Json),
        ("jsonb", LogicalType::Json),
    ];
    for (declared, logical) in &holds {
        assert!(
            dialect.holds(declared, logical),
            "{declared} holds {logical:?}"
        );
    }
    let not = [
        ("integer", LogicalType::Int64),
        ("smallint", LogicalType::Int32),
        ("real", LogicalType::Float64),
        ("bigint", LogicalType::Float64),
        ("numeric(10,2)", decimal(12, 4)),
        ("numeric(10,2)", decimal(10, 3)),
        ("numeric", decimal(10, 2)),
        ("text[]", LogicalType::Utf8),
        ("text", LogicalType::Json),
        ("bigint", LogicalType::Null),
    ];
    for (declared, logical) in &not {
        assert!(
            !dialect.holds(declared, logical),
            "{declared} holds {logical:?}"
        );
    }
}

fn owned(planner: &SqlPlanner<Postgres>, name: &str) -> Owned<'static> {
    let pipeline = PipelineId::parse("orders").expect("a pipeline");
    let owner = [vec![SqlValue::Text(pipeline.to_string())]];
    let found = [vec![SqlValue::Text(name.to_owned())]];
    planner
        .check(name)
        .expect("a name the destination may take")
        .answered(&(), &owner, &found)
        .expect("the answers")
        .owned(&pipeline)
        .expect("a table the pipeline owns")
}

fn table(name: &str) -> TableRef {
    TableRef {
        path: TablePath::new([name]).expect("a path"),
        name: name.into(),
        version: SchemaVersion(1),
        generation: None,
        merge: None,
    }
}

fn column(declared: &str) -> Column {
    Column {
        name: "n".to_owned(),
        declared: declared.to_owned(),
    }
}

/// What the planner plans for `change` of the table `t` whose target and staging have `declared`.
fn plan(dialect: Postgres, change: &TableChange, declared: &str) -> Vec<Statement> {
    let planner = SqlPlanner::try_new(dialect).expect("a planner");
    let owned = owned(&planner, "t");
    let columns = [column(declared)];
    planner
        .change(&owned, change, [&columns, &columns, &[]])
        .expect("a change the table reflects")
}

fn create(logical: LogicalType) -> TableChange {
    TableChange::Create {
        table: table("t"),
        schema: TableSchema::new(vec![Field::new("n", logical, true)]).expect("a schema"),
    }
}

fn widen(from: LogicalType, to: LogicalType) -> TableChange {
    TableChange::Widen {
        table: table("t"),
        column: "n".into(),
        from,
        to,
    }
}

fn alters(plan: &[Statement]) -> Vec<&str> {
    plan.iter()
        .map(|statement| statement.sql.as_str())
        .filter(|sql| sql.starts_with("ALTER") || sql.starts_with("CREATE TABLE"))
        .collect()
}

#[test]
fn a_narrower_type_changes_no_column_that_holds_it() {
    let decimal = |precision, scale| {
        LogicalType::Decimal(DecimalType::new(precision, scale).expect("a decimal"))
    };
    let dialect = Postgres::default();
    // Certification applies a create of the narrow type over the wide column, and a widen to it.
    let cases = [
        ("bigint", LogicalType::Int32, LogicalType::Int16),
        ("bigint", LogicalType::Int16, LogicalType::Int8),
        ("integer", LogicalType::Int16, LogicalType::Int8),
        (
            "double precision",
            LogicalType::Float32,
            LogicalType::Float32,
        ),
        ("numeric(12,4)", decimal(10, 2), decimal(8, 2)),
    ];
    for (declared, narrow, narrower) in cases {
        let created = plan(dialect, &create(narrow.clone()), declared);
        assert_eq!(
            alters(&created),
            Vec::<&str>::new(),
            "{declared}: {created:?}"
        );
        let widened = plan(dialect, &widen(narrower, narrow), declared);
        assert_eq!(widened, Vec::new(), "{declared}");
    }
    // A column of the other JSON type holds JSON too.
    for (setting, declared) in [(JsonColumn::Jsonb, "json"), (JsonColumn::Json, "jsonb")] {
        let dialect = Postgres::new(setting);
        let created = plan(dialect, &create(LogicalType::Json), declared);
        assert_eq!(alters(&created), Vec::<&str>::new(), "{declared}");
    }
}

#[test]
fn a_column_that_does_not_hold_the_type_is_widened() {
    let dialect = Postgres::default();
    let widened = plan(
        dialect,
        &widen(LogicalType::Int32, LogicalType::Int64),
        "integer",
    );
    let sql: Vec<&str> = widened
        .iter()
        .map(|statement| statement.sql.as_str())
        .collect();
    assert_eq!(sql.len(), 2, "{sql:?}");
    assert_eq!(sql[0], "ALTER TABLE \"t\" ALTER COLUMN \"n\" TYPE bigint");
    assert!(
        sql[1].ends_with("ALTER COLUMN \"n\" TYPE bigint"),
        "{sql:?}"
    );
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
    for name in ["pg_", "pg_x", "pg_catalog", "pg_é"] {
        assert!(dialect.reserves_table(name), "{name}");
    }
    // Postgres's own relations are named in lower case, and a quoted name compares with its case,
    // as the engine compares the prefix it escapes.
    for name in ["PG_x", "Pg_x", "pG_X", "PG_Accounts"] {
        assert!(!dialect.reserves_table(name), "{name}");
    }
    // Postgres cuts a name past 63 bytes, so two such names may be one.
    assert!(!dialect.reserves_table(&"a".repeat(63)));
    assert!(dialect.reserves_table(&"a".repeat(64)));
    assert!(!dialect.reserves_table(&format!("{}x", "é".repeat(31))));
    assert!(dialect.reserves_table(&"é".repeat(32)));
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
        let both = dialect.columns_of([name, "other"]);
        let bound = [name, "other"].map(|bound| SqlValue::Text(bound.to_owned()));
        assert_eq!(both.params, bound);
        assert_carries_no_chosen_text(&both.sql, name);
        assert!(
            both.sql.contains("$1") && both.sql.contains("$2"),
            "{both:?}"
        );
        assert!(!both.sql.contains("$3"), "{both:?}");
    }
}

#[test]
fn a_table_the_planner_creates_takes_all_its_columns_as_its_identity() {
    let dialect = Postgres::default();
    // The table as the planner names it, quoted or not.
    assert_eq!(
        dialect.identify("\"a\"\"b\"").as_deref(),
        Some("ALTER TABLE \"a\"\"b\" REPLICA IDENTITY FULL")
    );
    assert_eq!(
        dialect.identify("_nurt_segments").as_deref(),
        Some("ALTER TABLE _nurt_segments REPLICA IDENTITY FULL")
    );
}

#[test]
fn a_staging_table_is_emptied_under_a_lock_that_never_waits() {
    let dialect = Postgres::default();
    assert_eq!(
        dialect.empty_table("\"_nurt_staging__t\"").as_deref(),
        Some("TRUNCATE \"_nurt_staging__t\"")
    );
    assert_eq!(
        dialect.lock_alone("\"_nurt_staging__t\"").as_deref(),
        Some("LOCK TABLE \"_nurt_staging__t\" IN ACCESS EXCLUSIVE MODE NOWAIT")
    );
}

#[test]
fn the_indexes_to_retire_are_read_from_the_catalog_alone_by_their_first_column() {
    let dialect = Postgres::default();
    let led = dialect
        .indexes_and_tables_led_by("_nurt_pipeline")
        .expect("a query of the indexes led by a column");
    // It binds nothing, so it is sent as a simple query beside the tables without an identity.
    assert_eq!(led.params, []);
    assert!(led.sql.contains("'_nurt_pipeline'"), "{}", led.sql);
    assert!(led.sql.contains("indkey[0]"), "{}", led.sql);
    assert!(led.sql.contains(CURRENT_SCHEMA), "{}", led.sql);
    // Each index's name, then its table's.
    let selected = "SELECT _nurt_i.relname::pg_catalog.text, _nurt_c.relname::pg_catalog.text ";
    assert!(led.sql.starts_with(selected), "{}", led.sql);
    // A quote in the column ends no literal.
    let quoted = dialect.indexes_and_tables_led_by("a'b").expect("a query");
    assert!(quoted.sql.contains("'a''b'"), "{}", quoted.sql);
}

#[test]
fn the_tables_without_an_identity_are_read_from_the_catalog_alone() {
    let unidentified = Postgres::default()
        .unidentified()
        .expect("a query of the tables without an identity");
    assert_eq!(unidentified.params, []);
    assert_carries_no_chosen_text(&unidentified.sql, "_nurt_segments");
    assert!(
        !unidentified.sql.contains("pg_publication"),
        "{}",
        unidentified.sql
    );
}
