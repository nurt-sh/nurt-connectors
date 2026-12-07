mod server;

use std::sync::Arc;

use nurt_connector::{DecimalType, Field, LogicalType, TimeUnit};

use crate::types::{CatalogColumn, Native, Reading, Selected, Special, reading, selected};

/// A nullable column `c` of `declared`, its type's `typtype` and `typcategory` as the catalog
/// states them.
fn column(declared: &str, typtype: u8, category: u8) -> CatalogColumn {
    CatalogColumn {
        name: "c".to_owned(),
        declared: declared.to_owned(),
        typtype,
        category,
        not_null: false,
    }
}

/// A nullable column `c` of the base type `declared`, of `category`.
fn base(declared: &str, category: u8) -> CatalogColumn {
    column(declared, b'b', category)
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

/// Asserts that `column`, not read as text, lands as its text, read by `::text`.
fn reads_as_text(column: &CatalogColumn) {
    reads(column, LogicalType::Utf8, Selected::Text, None);
}

#[test]
fn natives_read_as_themselves() {
    use LogicalType as T;
    let natives = [
        ("boolean", b'B', T::Bool, Native::Boolean),
        ("smallint", b'N', T::Int16, Native::SmallInt),
        ("integer", b'N', T::Int32, Native::Integer),
        ("bigint", b'N', T::Int64, Native::BigInt),
        ("real", b'N', T::Float32, Native::Real),
        ("double precision", b'N', T::Float64, Native::Double),
        ("text", b'S', T::Utf8, Native::Text),
        ("bytea", b'U', T::Binary, Native::Bytea),
        ("uuid", b'U', T::Uuid, Native::Uuid),
        ("json", b'U', T::Json, Native::Json),
        ("jsonb", b'U', T::Json, Native::Jsonb),
    ];
    for (declared, category, logical, native) in natives {
        reads(
            &base(declared, category),
            logical,
            Selected::Native(native),
            None,
        );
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
            &base(declared, b'S'),
            T::Utf8,
            Selected::Native(Native::Text),
            None,
        );
    }

    // An `oid` is unsigned, so it is read as a `bigint`, which holds every one.
    reads(&base("oid", b'N'), T::Int64, Selected::BigInt, None);
}

#[test]
fn times_read_as_themselves_at_any_precision() {
    use LogicalType as T;
    // Each value is microseconds, whatever the precision the column rounds it to.
    let micro = TimeUnit::Microsecond;
    for declared in ["time without time zone", "time(0) without time zone"] {
        let column = base(declared, b'D');
        reads(
            &column,
            T::Time(micro),
            Selected::Native(Native::Time),
            None,
        );
    }
    let infinite = Some(Special::Infinite);
    reads(
        &base("date", b'D'),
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
            &base(declared, b'D'),
            T::Timestamp(micro, None),
            timestamp,
            infinite,
        );
    }
    for declared in ["timestamp with time zone", "timestamp(6) with time zone"] {
        let column = base(declared, b'D');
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
        reads_as_text(&base(declared, b'D'));
    }
}

#[test]
fn numeric_maps_by_its_typmod() {
    for (precision, scale) in [(1, 0), (10, 2), (38, 38), (39, 0), (76, 0), (76, 76)] {
        let declared = format!("numeric({precision},{scale})");
        reads(
            &base(&declared, b'N'),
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
        reads_as_text(&base(declared, b'N'));
    }
}

#[test]
fn unconstrained_numeric_reads_as_text() {
    reads_as_text(&base("numeric", b'N'));
}

#[test]
fn money_reads_as_its_number() {
    let money = base("money", b'N');
    reads(&money, LogicalType::Utf8, Selected::Number, None);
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
        reads(
            &base(declared, b'A'),
            LogicalType::Json,
            Selected::Array,
            lower,
        );
    }
    let pair = column("pair", b'c', b'C');
    reads(&pair, LogicalType::Json, Selected::Json, None);
    // The vectors of the catalog count from 0, so they are read as their text.
    for declared in ["int2vector", "oidvector"] {
        reads_as_text(&base(declared, b'A'));
    }
}

#[test]
fn domains_read_as_their_base() {
    // Discovery states a domain as its base type, which it then reads as.
    let over_numeric = base("numeric(10,2)", b'N');
    let numeric = Selected::Native(Native::Numeric {
        precision: 10,
        scale: 2,
    });
    reads(
        &over_numeric,
        decimal(10, 2),
        numeric,
        Some(Special::NotANumber),
    );
    let over_array = base("integer[]", b'A');
    let lower = Some(Special::LowerBound);
    reads(&over_array, LogicalType::Json, Selected::Array, lower);
    // A domain stated as itself is read as its text, which is its base's.
    reads_as_text(&column("positive", b'd', b'N'));
}

#[test]
fn every_other_type_reads_as_its_text() {
    let bases = [
        ("time with time zone", b'D'),
        ("time(3) with time zone", b'D'),
        ("interval", b'T'),
        ("interval(3)", b'T'),
        ("interval day to second", b'T'),
        ("bit(3)", b'V'),
        ("bit varying(5)", b'V'),
        ("inet", b'I'),
        ("cidr", b'I'),
        ("macaddr", b'U'),
        ("macaddr8", b'U'),
        ("point", b'G'),
        ("line", b'G'),
        ("lseg", b'G'),
        ("box", b'G'),
        ("path", b'G'),
        ("polygon", b'G'),
        ("circle", b'G'),
        ("tsvector", b'U'),
        ("tsquery", b'U'),
        ("xml", b'U'),
        ("pg_lsn", b'U'),
        ("regclass", b'N'),
        ("regtype", b'N'),
        ("\"char\"", b'Z'),
        ("xid", b'U'),
        ("xid8", b'U'),
        ("pg_snapshot", b'U'),
        ("hstore", b'U'),
        ("ltree", b'U'),
        ("citext", b'S'),
        ("geometry", b'U'),
        // A name `declared` does not take, which another schema's type may bear.
        ("Integer", b'U'),
        ("public.integer", b'N'),
    ];
    for (declared, category) in bases {
        reads_as_text(&base(declared, category));
    }
    let others = [
        column("mood", b'e', b'E'),
        column("int4range", b'r', b'R'),
        column("tstzrange", b'r', b'R'),
        column("int4multirange", b'm', b'R'),
        column("anyarray", b'p', b'P'),
    ];
    for other in &others {
        reads_as_text(other);
    }
}

#[test]
fn as_text_reads_any_column_as_text() {
    let columns = [
        base("integer", b'N'),
        base("date", b'D'),
        base("timestamp with time zone", b'D'),
        base("numeric(10,2)", b'N'),
        base("numeric", b'N'),
        base("oid", b'N'),
        base("json", b'U'),
        base("integer[]", b'A'),
        column("pair", b'c', b'C'),
        column("mood", b'e', b'E'),
    ];
    for column in &columns {
        let expected = Reading {
            field: Field::new("c", LogicalType::Utf8, true),
            selected: Selected::Text,
            special: None,
        };
        assert_eq!(reading(column, true), expected, "{}", column.declared);
    }
    // Text of every kind is read as itself, a `character`'s padding included, which `::text`
    // would cut.
    for declared in ["text", "character(5)", "character varying(3)", "name"] {
        let expected = Reading {
            field: Field::new("c", LogicalType::Utf8, true),
            selected: Selected::Native(Native::Text),
            special: None,
        };
        assert_eq!(reading(&base(declared, b'S'), true), expected, "{declared}");
    }
    // A `money` is read as its number either way: its own text follows the server's locale.
    let money = reading(&base("money", b'N'), true);
    assert_eq!(money, reading(&base("money", b'N'), false));
}

#[test]
fn a_not_null_column_is_not_nullable() {
    for (declared, category) in [("integer", b'N'), ("interval", b'T'), ("integer[]", b'A')] {
        for as_text in [false, true] {
            let column = CatalogColumn {
                not_null: true,
                ..base(declared, category)
            };
            let read = reading(&column, as_text);
            assert!(!read.field.is_nullable(), "{declared}");
            assert_eq!(read.field.name(), "c");
        }
    }
}

#[test]
fn each_reading_selects_its_expression() {
    let quoted = "\"a\"\"b\"";
    let expressions = [
        (base("integer", b'N'), false, quoted.to_owned()),
        (base("character(5)", b'S'), true, quoted.to_owned()),
        (base("oid", b'N'), false, format!("{quoted}::bigint")),
        (base("interval", b'T'), false, format!("{quoted}::text")),
        (base("date", b'D'), true, format!("{quoted}::text")),
        (
            base("money", b'N'),
            false,
            format!("{quoted}::numeric::text"),
        ),
        (
            column("pair", b'c', b'C'),
            false,
            format!("to_json({quoted})"),
        ),
        (
            base("integer[]", b'A'),
            false,
            format!(
                "CASE WHEN array_dims({quoted}) COLLATE \"C\" !~ '^(\\[1:[0-9]+\\])+$' \
                 THEN to_json(array_dims({quoted})) ELSE to_json({quoted}) END"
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
    ];
    for (selected, native) in natives {
        assert_eq!(selected.native(), native, "{selected:?}");
    }
}

#[test]
fn a_native_lands_as_the_logical_type_of_its_arrow_type() {
    let natives = [
        Native::Boolean,
        Native::SmallInt,
        Native::Integer,
        Native::BigInt,
        Native::Real,
        Native::Double,
        Native::Numeric {
            precision: 38,
            scale: 4,
        },
        Native::Numeric {
            precision: 39,
            scale: 39,
        },
        Native::Text,
        Native::Bytea,
        Native::Date,
        Native::Time,
        Native::Timestamp,
        Native::TimestampTz,
        Native::Uuid,
        Native::Json,
        Native::Jsonb,
    ];
    for native in natives {
        assert_eq!(native.logical().to_arrow(), native.data_type(), "{native}");
    }
}

#[test]
fn a_reading_is_decoded_into_its_field() {
    let columns = [
        (base("uuid", b'U'), Some(LogicalType::Uuid)),
        (base("jsonb", b'U'), Some(LogicalType::Json)),
        (base("integer[]", b'A'), Some(LogicalType::Json)),
        (base("date", b'D'), None),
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
