mod server;

use std::sync::Arc;

use nurt_connector::{DecimalType, Field, LogicalType, TimeUnit};

use crate::types::{
    CatalogColumn, Collation, Native, Order, Reading, Selected, Special, Tree, Typed, reading,
    selected,
};

/// A nullable column `c` of `declared`, whose resolved type's `typtype` is `typtype`, neither an
/// array nor holding anything below it.
fn column(declared: &str, typtype: u8) -> CatalogColumn {
    CatalogColumn {
        name: "c".to_owned(),
        declared: declared.to_owned(),
        typtype,
        array: false,
        tree: Tree::default(),
        not_null: false,
        domain: false,
        collation: None,
        typed: Typed::default(),
    }
}

/// A nullable column `c` of the base type `declared`.
fn base(declared: &str) -> CatalogColumn {
    column(declared, b'b')
}

/// A nullable column `c` of the array type `declared`, holding no array below its top.
fn array(declared: &str) -> CatalogColumn {
    CatalogColumn {
        array: true,
        ..base(declared)
    }
}

/// A nullable column `c` of the composite type `declared`, holding no array below its top.
fn composite(declared: &str) -> CatalogColumn {
    column(declared, b'c')
}

/// `column`, whose type holds an array below its top.
fn holding(column: CatalogColumn) -> CatalogColumn {
    let tree = Tree {
        nests_array: true,
        ..column.tree
    };
    CatalogColumn { tree, ..column }
}

/// `column`, whose type holds a type with a function cast to JSON.
fn casting(column: CatalogColumn) -> CatalogColumn {
    let tree = Tree {
        casts_to_json: true,
        ..column.tree
    };
    CatalogColumn { tree, ..column }
}

/// `column`, whose type holds below its top an array whose text shows no bounds.
fn vectoring(column: CatalogColumn) -> CatalogColumn {
    let tree = Tree {
        nests_vector: true,
        ..column.tree
    };
    CatalogColumn { tree, ..column }
}

fn decimal(precision: u8, scale: u8) -> LogicalType {
    LogicalType::Decimal(DecimalType::new(precision, scale).expect("a valid decimal"))
}

fn utc() -> LogicalType {
    LogicalType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
}

/// Asserts that `column`, not read as text, lands as `logical`, read as `selected`, refusing
/// `special`.
fn reads(
    column: &CatalogColumn,
    logical: LogicalType,
    selected: Selected,
    special: Option<Special>,
) {
    let expected = Reading {
        field: Field::new("c", logical, true),
        selected,
        special,
    };
    assert_eq!(reading(column, false), expected, "{}", column.declared);
}

/// Asserts that `column`, not read as text, lands as its text, by its type's output function.
fn reads_as_text(column: &CatalogColumn) {
    reads(column, LogicalType::Utf8, Selected::Text, None);
}

#[test]
fn natives_read_as_themselves() {
    use LogicalType as T;
    let natives = [
        ("boolean", T::Bool, Native::Boolean),
        ("smallint", T::Int16, Native::SmallInt),
        ("integer", T::Int32, Native::Integer),
        ("bigint", T::Int64, Native::BigInt),
        ("real", T::Float32, Native::Real),
        ("double precision", T::Float64, Native::Double),
        ("text", T::Utf8, Native::Text),
        ("bytea", T::Binary, Native::Bytea),
        ("uuid", T::Uuid, Native::Uuid),
        ("json", T::Json, Native::Json),
        ("jsonb", T::Json, Native::Jsonb),
    ];
    for (declared, logical, native) in natives {
        reads(&base(declared), logical, Selected::Native(native), None);
    }

    // Text of every kind, whose binary form is its text, a `character`'s padding included.
    for declared in [
        "character varying(10)",
        "character varying",
        "character(5)",
        "character",
        "bpchar",
        "name",
    ] {
        reads(
            &base(declared),
            T::Utf8,
            Selected::Native(Native::Text),
            None,
        );
    }

    // An `oid` is unsigned, so it is read as a `bigint`, which holds every one.
    reads(&base("oid"), T::Int64, Selected::BigInt, None);
}

#[test]
fn times_read_as_themselves_at_any_precision() {
    use LogicalType as T;
    // Each value is microseconds, whatever the precision the column rounds it to.
    let micro = TimeUnit::Microsecond;
    for declared in ["time without time zone", "time(0) without time zone"] {
        let column = base(declared);
        reads(
            &column,
            T::Time(micro),
            Selected::Native(Native::Time),
            None,
        );
    }
    let infinite = Some(Special::OutOfRange);
    reads(
        &base("date"),
        T::Date,
        Selected::Native(Native::Date),
        infinite,
    );
    for declared in [
        "timestamp without time zone",
        "timestamp(3) without time zone",
    ] {
        let timestamp = Selected::Native(Native::Timestamp);
        reads(
            &base(declared),
            T::Timestamp(micro, None),
            timestamp,
            infinite,
        );
    }
    for declared in ["timestamp with time zone", "timestamp(6) with time zone"] {
        let column = base(declared);
        reads(
            &column,
            utc(),
            Selected::Native(Native::TimestampTz),
            infinite,
        );
    }
    // A precision no time takes is no type the table reads.
    for declared in [
        "time() without time zone",
        "time(x) without time zone",
        "time(3 without time zone",
        "time(3)  without time zone",
    ] {
        reads_as_text(&base(declared));
    }
}

#[test]
fn numeric_maps_by_its_typmod() {
    for (precision, scale) in [(1, 0), (10, 2), (38, 38), (39, 0), (76, 0), (76, 76)] {
        let declared = format!("numeric({precision},{scale})");
        reads(
            &base(&declared),
            decimal(precision, scale),
            Selected::Native(Native::Numeric { precision, scale }),
            Some(Special::NotANumber),
        );
    }
    // A precision past what a decimal holds, a negative scale and a scale past the precision,
    // which Postgres takes since 15, have no decimal of theirs.
    for declared in [
        "numeric(77,0)",
        "numeric(1000,2)",
        "numeric(5,-2)",
        "numeric(3,5)",
    ] {
        reads_as_text(&base(declared));
    }
}

#[test]
fn unconstrained_numeric_reads_as_text() {
    reads_as_text(&base("numeric"));
}

#[test]
fn money_reads_as_its_number() {
    reads(&base("money"), LogicalType::Utf8, Selected::Number, None);
}

#[test]
fn arrays_and_composites_read_as_json() {
    let lower = Some(Special::LowerBound);
    for declared in [
        "integer[]",
        "text[]",
        "numeric(10,2)[]",
        "timestamp with time zone[]",
        "pair[]",
    ] {
        reads(&array(declared), LogicalType::Json, Selected::Array, lower);
    }
    reads(&composite("pair"), LogicalType::Json, Selected::Json, None);
    // The vectors of the catalog are arrays that count from 0, so they are read as their text.
    for declared in ["int2vector", "oidvector"] {
        reads_as_text(&array(declared));
    }
    // A type whose name ends as an array's is told by the catalog, never by its name.
    reads_as_text(&base("integer[]"));
}

#[test]
fn an_array_below_the_top_of_a_value_is_refused_where_its_text_shows_bounds() {
    // An array of composites holding arrays, an array of a domain over an array, and a
    // composite holding one.
    let nested = Some(Special::NestedLowerBound);
    let arrays = [holding(array("holder[]")), holding(array("da[]"))];
    for column in &arrays {
        reads(column, LogicalType::Json, Selected::Nested, nested);
    }
    let holder = holding(composite("holder"));
    reads(&holder, LogicalType::Json, Selected::Nested, nested);
}

#[test]
fn a_value_holding_a_type_cast_to_json_reads_as_its_text() {
    // `to_json` would call the cast's function in place of the type's text.
    let columns = [
        casting(array("hstore[]")),
        casting(composite("tagged")),
        casting(holding(composite("tagged"))),
    ];
    for column in &columns {
        reads_as_text(column);
    }
}

#[test]
fn a_value_holding_an_array_whose_text_shows_no_bounds_reads_as_its_text() {
    // An `int2vector` or an `oidvector` below the top counts from 0, which `to_json` drops and
    // its text never shows.
    let columns = [
        vectoring(array("int2vector[]")),
        vectoring(composite("vectors")),
        vectoring(holding(composite("vectors"))),
    ];
    for column in &columns {
        reads_as_text(column);
    }
}

#[test]
fn domains_read_as_their_base() {
    // Discovery states a domain as its base type, which it then reads as.
    let numeric = Selected::Native(Native::Numeric {
        precision: 10,
        scale: 2,
    });
    let not_a_number = Some(Special::NotANumber);
    reads(
        &base("numeric(10,2)"),
        decimal(10, 2),
        numeric,
        not_a_number,
    );
    let lower = Some(Special::LowerBound);
    reads(
        &array("integer[]"),
        LogicalType::Json,
        Selected::Array,
        lower,
    );
    // A domain stated as itself is read as its text, which is its base's.
    reads_as_text(&column("positive", b'd'));
}

#[test]
fn every_other_type_reads_as_its_text() {
    let bases = [
        "time with time zone",
        "time(3) with time zone",
        "interval",
        "interval(3)",
        "interval day to second",
        "bit(3)",
        "bit varying(5)",
        "inet",
        "cidr",
        "macaddr",
        "macaddr8",
        "point",
        "line",
        "lseg",
        "box",
        "path",
        "polygon",
        "circle",
        "tsvector",
        "tsquery",
        "xml",
        "pg_lsn",
        "regclass",
        "regtype",
        "\"char\"",
        "xid",
        "xid8",
        "pg_snapshot",
        "hstore",
        "ltree",
        "citext",
        "geometry",
        // A name `declared` does not take, which another schema's type may bear.
        "Integer",
        "public.integer",
    ];
    for declared in bases {
        reads_as_text(&base(declared));
    }
    let others = [
        column("mood", b'e'),
        column("int4range", b'r'),
        column("tstzrange", b'r'),
        column("int4multirange", b'm'),
        column("anyarray", b'p'),
    ];
    for other in &others {
        reads_as_text(other);
    }
}

#[test]
fn as_text_reads_any_column_as_text() {
    let columns = [
        base("integer"),
        base("date"),
        base("timestamp with time zone"),
        base("numeric(10,2)"),
        base("numeric"),
        base("money"),
        base("oid"),
        base("json"),
        array("integer[]"),
        holding(composite("holder")),
        composite("pair"),
        column("mood", b'e'),
    ];
    for column in &columns {
        let expected = Reading {
            field: Field::new("c", LogicalType::Utf8, true),
            selected: Selected::Text,
            special: None,
        };
        assert_eq!(reading(column, true), expected, "{}", column.declared);
    }
    // Text of every kind is read as itself, a `character`'s padding included.
    for declared in ["text", "character(5)", "character varying(3)", "name"] {
        let expected = Reading {
            field: Field::new("c", LogicalType::Utf8, true),
            selected: Selected::Native(Native::Text),
            special: None,
        };
        assert_eq!(reading(&base(declared), true), expected, "{declared}");
    }
}

#[test]
fn a_not_null_column_is_not_nullable() {
    for column in [base("integer"), base("interval"), array("integer[]")] {
        for as_text in [false, true] {
            let column = CatalogColumn {
                not_null: true,
                ..column.clone()
            };
            let read = reading(&column, as_text);
            assert!(!read.field.is_nullable(), "{}", column.declared);
            assert_eq!(read.field.name(), "c");
        }
    }
}

#[test]
fn each_reading_selects_its_expression() {
    let quoted = "\"a\"\"b\"";
    let text = format!(
        "CASE WHEN {quoted} IS NOT DISTINCT FROM NULL THEN NULL ELSE format('%s', {quoted}) END"
    );
    let nested = holding(composite("holder"));
    let expressions = [
        (base("integer"), false, quoted.to_owned()),
        (base("character(5)"), true, quoted.to_owned()),
        (base("oid"), false, format!("{quoted}::bigint")),
        (base("interval"), false, text.clone()),
        (base("date"), true, text.clone()),
        (base("money"), true, text),
        (base("money"), false, format!("{quoted}::numeric::text")),
        (composite("pair"), false, format!("to_json({quoted})")),
        (
            array("integer[]"),
            false,
            format!(
                "CASE WHEN array_dims({quoted}) COLLATE \"C\" !~ '^(\\[1:[0-9]+\\])+$' \
                 THEN '\"\"'::json ELSE to_json({quoted}) END"
            ),
        ),
        (
            nested,
            false,
            format!(
                "CASE WHEN format('%s', {quoted}) COLLATE \"C\" \
                 ~ '\\[-?[0-9]+:-?[0-9]+\\](\\[-?[0-9]+:-?[0-9]+\\])*=' \
                 THEN '\"\"'::json ELSE to_json({quoted}) END"
            ),
        ),
    ];
    for (column, as_text, expression) in expressions {
        let read = reading(&column, as_text);
        assert_eq!(selected(quoted, &read), expression, "{}", column.declared);
    }
}

#[test]
fn each_selection_is_read_in_the_binary_form_of_its_type() {
    let natives = [
        (Selected::Native(Native::Date), Native::Date),
        (Selected::Native(Native::Jsonb), Native::Jsonb),
        (Selected::BigInt, Native::BigInt),
        (Selected::Text, Native::Text),
        (Selected::Number, Native::Text),
        (Selected::Json, Native::Json),
        (Selected::Array, Native::Json),
        (Selected::Nested, Native::Json),
    ];
    for (selected, native) in natives {
        assert_eq!(selected.native(), native, "{selected:?}");
    }
}

#[test]
fn a_reading_is_decoded_into_its_field() {
    let nested = holding(composite("holder"));
    let columns = [
        (base("uuid"), Some(LogicalType::Uuid)),
        (base("jsonb"), Some(LogicalType::Json)),
        (array("integer[]"), Some(LogicalType::Json)),
        (nested, Some(LogicalType::Json)),
        (base("date"), None),
    ];
    for (column, extension) in columns {
        let read = reading(&column, false);
        let decoded = read.column();
        assert_eq!(decoded.field, read.field.to_arrow(), "{}", column.declared);
        let named = Field::extension_type(&decoded.field);
        assert_eq!(named, extension, "{}", column.declared);
        assert_eq!(decoded.native, read.selected.native());
        assert_eq!(decoded.special, read.special);
    }
}

/// A collation orders as another where every field but their names is the same, and never where
/// any one of them differs.
#[test]
fn a_collation_orders_as_another_by_what_it_is_never_by_its_name() {
    let icu = Collation {
        name: "public.english".to_owned(),
        provider: "i".to_owned(),
        deterministic: true,
        collate: String::new(),
        ctype: String::new(),
        locale: "en".to_owned(),
        rules: String::new(),
    };
    let renamed = Collation {
        name: "public.\"en-x-icu\"".to_owned(),
        ..icu.clone()
    };
    assert!(icu.orders_as(&renamed));
    let others = [
        Collation {
            provider: "b".to_owned(),
            ..icu.clone()
        },
        Collation {
            deterministic: false,
            ..icu.clone()
        },
        Collation {
            collate: "en_US.utf8".to_owned(),
            ..icu.clone()
        },
        Collation {
            ctype: "en_US.utf8".to_owned(),
            ..icu.clone()
        },
        Collation {
            locale: "de".to_owned(),
            ..icu.clone()
        },
        Collation {
            rules: "&a < b".to_owned(),
            ..icu.clone()
        },
    ];
    for other in others {
        assert!(!icu.orders_as(&other), "{other:?}");
        assert!(!other.orders_as(&icu), "{other:?}");
    }
}

/// A collation is named in a refusal with what orders it beside its name: its provider and
/// locale, libc's `LC_CTYPE` where it is not its `LC_COLLATE`, and, where they are not the
/// default, that it is nondeterministic and its ICU rules; so two collations of one name that
/// differ in any of these are named apart.
#[test]
fn a_collation_is_described_by_all_that_orders_it() {
    let collation = |provider: &str, deterministic: bool, rules: &str| Collation {
        name: "public.mine".to_owned(),
        provider: provider.to_owned(),
        deterministic,
        collate: "C".to_owned(),
        ctype: "C".to_owned(),
        locale: "en".to_owned(),
        rules: rules.to_owned(),
    };
    for (described, expected) in [
        (collation("c", true, ""), r#"public.mine (libc "C")"#),
        (collation("i", true, ""), r#"public.mine (icu "en")"#),
        (
            collation("i", false, ""),
            r#"public.mine (icu "en", nondeterministic)"#,
        ),
        (
            collation("i", true, "&b < a"),
            r#"public.mine (icu "en", rules "&b < a")"#,
        ),
        (
            collation("i", false, "&b < a"),
            r#"public.mine (icu "en", nondeterministic, rules "&b < a")"#,
        ),
    ] {
        assert_eq!(described.described(), expected);
    }
}

/// A tree built without the walk of a column's types, as a synthetic column's, is never ordered:
/// its order is unknown until the walk says otherwise.
#[test]
fn a_tree_built_without_the_walk_is_ordered_by_nothing() {
    assert_eq!(Order::default(), Order::Unknown);
    assert_eq!(Tree::default().order, Order::Unknown);
}
