//! What a read's statements bind as parameters: texts a read was given, a resumed key's and a
//! plan's bounds, each sent as the text of an array of its column's type, which that type's input
//! function reads, and the server's refusal of one told as the read's own.

use std::error::Error;

use bytes::{BufMut as _, BytesMut};
use nurt_connector::ConnectorError;
use nurt_connector::codes::VALUE_REFUSED;
use tokio_postgres::types::{Format, IsNull, ToSql, Type, to_sql_checked};

use super::only;
use crate::connect;
use crate::source::catalog::{self, Table};
use crate::source::part::Part;

/// A parameter `$n`, an array of the type of `table`'s column `column`, as Postgres infers it from
/// the column: the text of an array, as [`array`] writes it and bound as [`Text`], is read by the
/// input function of the column's own type, a domain's constraints among it.
///
/// A parameter of the column's type alone would be read as the type a domain is over: Postgres
/// takes a domain as its base type where it infers a type in common with another.
pub(crate) fn typed(table: &Table, column: usize, n: usize) -> String {
    format!(
        "CASE WHEN false THEN ARRAY[(SELECT {} FROM {}{} LIMIT 0)] ELSE ${n} END",
        connect::quoted(&table.columns[column].0.name),
        only(table),
        catalog::in_sql(&table.schema, &table.name)
    )
}

/// `texts` as the text of an array: each element quoted, its `"` and `\` escaped by a `\`, which
/// an array's input reads back as it was.
pub(crate) fn array(texts: &[&str]) -> String {
    let mut array = String::from("{");
    for (index, text) in texts.iter().enumerate() {
        if index > 0 {
            array.push(',');
        }
        array.push('"');
        for character in text.chars() {
            if matches!(character, '"' | '\\') {
                array.push('\\');
            }
            array.push(character);
        }
        array.push('"');
    }
    array.push('}');
    array
}

/// The statement that answers whether a read of `part` of `table` may resume past the key whose
/// texts are `$1` to `$n`, the key's columns', each the text of an array of it alone: true where
/// the key's leading column lies in the range, from the low bound that follows them to the high
/// one that follows it, as the range has them, compared by the operators of the column's ordering.
///
/// Each text is read by its column's type, which refuses one it does not read.
pub(crate) fn within(table: &Table, part: &Part) -> String {
    let element = |column: usize, n: usize| format!("({})[1]", typed(table, column, n));
    let keys: Vec<String> = table
        .key
        .iter()
        .enumerate()
        .map(|(place, &column)| element(column, place + 1))
        .collect();
    let mut conditions = vec![format!("pg_catalog.num_nulls({}) = 0", keys.join(", "))];
    let lead = table.key.first().zip(table.compared.first());
    if let (Part::Range(range), Some((&lead, ordering))) = (part, lead) {
        let mut next = keys.len();
        for (end, operator) in [
            (&range.low, &ordering.at_least),
            (&range.high, &ordering.less),
        ] {
            if end.is_some() {
                next += 1;
                conditions.push(format!(
                    "{} {} {}",
                    keys[0],
                    operator.sql(),
                    element(lead, next)
                ));
            }
        }
    }
    format!("SELECT {}", conditions.join(" AND "))
}

/// `error`, the failure of a statement that read texts a read was given by their columns' types; or
/// `refusal`, where it is the server's refusal of one of them, `value_refused`: a data exception,
/// or a constraint, as a domain's, the value broke.
pub(crate) fn refusing_values(
    error: ConnectorError,
    refusal: impl FnOnce() -> ConnectorError,
) -> ConnectorError {
    if error.code() == Some(VALUE_REFUSED) {
        refusal()
    } else {
        error
    }
}

/// A text bound as a parameter of whatever type the server infers for it, sent as text, which
/// that type's own input function reads.
#[derive(Debug)]
pub(crate) struct Text<'a>(pub &'a str);

impl ToSql for Text<'_> {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        out.put_slice(self.0.as_bytes());
        Ok(IsNull::No)
    }

    fn accepts(_: &Type) -> bool {
        true
    }

    fn encode_format(&self, _: &Type) -> Format {
        Format::Text
    }

    to_sql_checked!();
}
