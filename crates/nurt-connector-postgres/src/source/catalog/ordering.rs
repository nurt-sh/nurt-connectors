//! How Postgres compares a column's values: the operators of its type's default btree ordering,
//! by strategy, which a read names in its statements with their schemas.
//!
//! A bare operator is found through a session's `search_path`, `pg_catalog` alone for the source.
//! There Postgres takes a type of an extension, as `citext`, by an operator of the type it casts
//! to, which orders its values apart from the type's own ordering, by which `ORDER BY` and the
//! ranking of a plan's bounds order them. So a read compares by the operators its column's ordering
//! holds, each named `OPERATOR("s".>)`: the schema a quoted identifier, and the name as the catalog
//! holds it, of the characters an operator's name may hold alone.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use nurt_connector::Result;
use tokio_postgres::Transaction;

use crate::connect;

/// An operator a statement names: its schema and its name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Operator {
    /// The schema the operator is in.
    pub schema: String,
    /// The operator's name, of the characters an operator's name may hold alone.
    pub name: String,
}

impl Operator {
    /// The operator as a statement names it, `OPERATOR("s".>)`, its schema quoted.
    pub(crate) fn sql(&self) -> String {
        format!("OPERATOR({}.{})", connect::quoted(&self.schema), self.name)
    }
}

/// The operators of a column's type's default btree ordering that a read compares its values by,
/// each by its strategy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Ordering {
    /// Less than, strategy 1.
    pub less: Operator,
    /// Equal, strategy 3.
    pub equal: Operator,
    /// Greater than or equal, strategy 4.
    pub at_least: Operator,
    /// Greater than, strategy 5.
    pub greater: Operator,
}

#[cfg(any(test, feature = "fuzzing"))]
impl Ordering {
    /// The ordering whose operators are `<`, `=`, `>=` and `>` of `schema`, as a built-in type's
    /// are of `pg_catalog`: a test's, and a fuzz target's tables'.
    pub(crate) fn of(schema: &str) -> Self {
        let operator = |name: &str| Operator {
            schema: schema.to_owned(),
            name: name.to_owned(),
        };
        Self {
            less: operator("<"),
            equal: operator("="),
            at_least: operator(">="),
            greater: operator(">"),
        }
    }
}

/// The strategies of a btree ordering a read names, as `pg_amop` numbers them.
const STRATEGIES: [i32; 4] = [1, 3, 4, 5];

/// The operators of the default btree ordering of the type of each column the arrays `$1` and
/// `$2` name together, a relation's oid and the column's name, a domain resolved through its bases
/// to the first type that is none: the column, then each operator's strategy, its schema and its
/// name, of strategies 1, 3, 4 and 5.
///
/// The ordering is the default operator class of `btree` that Postgres's `GetDefaultOpClass`
/// takes for the type: its own, where it has one; otherwise, of the types it is binary-coercible
/// to, and of the polymorphic types `anyenum`, `anyarray`, `anyrange`, `anymultirange` and
/// `record` the type is a kind of, the single class whose type is preferred in the type's own
/// category, as `varchar` takes `text`'s, or else the only class there is. Where two tie, none:
/// Postgres orders no such type. A column whose type takes none gives no row.
///
/// It does not count a default class on `any`, `anyelement`, `anynonarray`, `anycompatible`,
/// `anycompatiblearray`, `anycompatiblenonarray`, `anycompatiblerange`,
/// `anycompatiblemultirange` or `record[]`, which `GetDefaultOpClass` counts too, and only a
/// superuser can make. Where one stands, the query finds none for a type Postgres orders by that
/// class alone, so a cursor of the type is refused and a key of it read whole; and where that
/// class ties the class the query finds, Postgres orders by neither, and refuses the read's
/// `ORDER BY`.
const ORDERINGS: &str = "\
    WITH RECURSIVE asked(rel, name, type, depth) AS ( \
        SELECT a.attrelid, a.attname::pg_catalog.text, a.atttypid, 0 \
        FROM ROWS FROM (pg_catalog.unnest($1::pg_catalog.oid[]), \
            pg_catalog.unnest($2::pg_catalog.text[])) AS q(rel, name) \
        JOIN pg_catalog.pg_attribute a ON a.attrelid = q.rel AND a.attname = q.name \
        WHERE a.attnum > 0 AND NOT a.attisdropped \
        UNION ALL \
        SELECT r.rel, r.name, d.typbasetype, r.depth + 1 FROM asked r \
        JOIN pg_catalog.pg_type d ON d.oid = r.type WHERE d.typtype = 'd' \
    ), \
    base AS ( \
        SELECT DISTINCT ON (rel, name) rel, name, type FROM asked \
        ORDER BY rel, name, depth DESC \
    ) \
    SELECT b.rel, b.name, o.amopstrategy::pg_catalog.int4, n.nspname::pg_catalog.text, \
        p.oprname::pg_catalog.text \
    FROM base b \
    JOIN pg_catalog.pg_type t ON t.oid = b.type \
    CROSS JOIN LATERAL ( \
        SELECT pick.opcfamily, pick.opcintype, pick.opcmethod FROM ( \
        SELECT c.opcfamily, c.opcintype, c.opcmethod, c.opcintype = t.oid AS exact, \
            c.opcintype <> t.oid AND i.typispreferred AND i.typcategory = t.typcategory \
                AS preferred, \
            pg_catalog.count(*) FILTER (WHERE c.opcintype = t.oid) OVER () AS exacts, \
            pg_catalog.count(*) FILTER (WHERE c.opcintype <> t.oid AND i.typispreferred \
                AND i.typcategory = t.typcategory) OVER () AS preferreds, \
            pg_catalog.count(*) OVER () AS candidates \
        FROM pg_catalog.pg_opclass c \
        JOIN pg_catalog.pg_am m ON m.oid = c.opcmethod AND m.amname = 'btree' \
        JOIN pg_catalog.pg_type i ON i.oid = c.opcintype \
        WHERE c.opcdefault AND (c.opcintype = t.oid \
            OR c.opcintype = CASE t.typtype \
                WHEN 'e' THEN 'pg_catalog.anyenum'::pg_catalog.regtype \
                WHEN 'r' THEN 'pg_catalog.anyrange'::pg_catalog.regtype \
                WHEN 'm' THEN 'pg_catalog.anymultirange'::pg_catalog.regtype \
                WHEN 'c' THEN 'pg_catalog.record'::pg_catalog.regtype END \
            OR (t.typelem <> 0 \
                AND t.typsubscript = 'pg_catalog.array_subscript_handler'::pg_catalog.regproc \
                AND c.opcintype = 'pg_catalog.anyarray'::pg_catalog.regtype) \
            OR EXISTS (SELECT 1 FROM pg_catalog.pg_cast k WHERE k.castsource = t.oid \
                AND k.casttarget = c.opcintype AND k.castmethod = 'b' AND k.castcontext = 'i')) \
        ) AS pick \
        WHERE (pick.exact AND pick.exacts = 1) \
            OR (pick.exacts = 0 AND pick.preferred AND pick.preferreds = 1) \
            OR (pick.exacts = 0 AND pick.preferreds = 0 AND pick.candidates = 1) \
    ) AS c \
    JOIN pg_catalog.pg_amop o ON o.amopfamily = c.opcfamily AND o.amopmethod = c.opcmethod \
        AND o.amoplefttype = c.opcintype AND o.amoprighttype = c.opcintype \
        AND o.amopstrategy IN (1, 3, 4, 5) \
    JOIN pg_catalog.pg_operator p ON p.oid = o.amopopr \
    JOIN pg_catalog.pg_namespace n ON n.oid = p.oprnamespace \
    ORDER BY b.rel, b.name, o.amopstrategy";

/// A column, by its relation's oid and its name.
pub(crate) type ColumnKey = (u32, String);

/// The ordering of each of `asked`, columns of relations, read in `tx`; a column whose type takes
/// no default btree ordering, or whose ordering's operators a statement cannot name as they stand,
/// has none.
pub(crate) async fn orderings(
    tx: &Transaction<'_>,
    asked: &[ColumnKey],
) -> Result<BTreeMap<ColumnKey, Ordering>> {
    let relations: Vec<u32> = asked.iter().map(|(relation, _)| *relation).collect();
    let names: Vec<&str> = asked.iter().map(|(_, name)| name.as_str()).collect();
    let reading = connect::source_failed("reading the columns' orderings");
    let rows = tx
        .query(ORDERINGS, &[&relations, &names])
        .await
        .map_err(&reading)?;
    let mut operators: Vec<(u32, String, i32, String, String)> = Vec::with_capacity(rows.len());
    for row in rows {
        operators.push((
            row.try_get(0).map_err(&reading)?,
            row.try_get(1).map_err(&reading)?,
            row.try_get(2).map_err(&reading)?,
            row.try_get(3).map_err(&reading)?,
            row.try_get(4).map_err(&reading)?,
        ));
    }
    Ok(assembled(operators))
}

/// The orderings `operators` hold, each a column, by its relation's oid and its name, then the
/// strategy, the schema and the name of one of its ordering's operators: a column whose operators
/// lack one of the strategies a read names, or bear a name a statement cannot hold as it stands,
/// has none.
fn assembled(operators: Vec<(u32, String, i32, String, String)>) -> BTreeMap<ColumnKey, Ordering> {
    let mut found: BTreeMap<ColumnKey, BTreeMap<i32, Operator>> = BTreeMap::new();
    for (relation, column, strategy, schema, name) in operators {
        found
            .entry((relation, column))
            .or_default()
            .insert(strategy, Operator { schema, name });
    }
    let mut orderings = BTreeMap::new();
    for (column, mut operators) in found {
        let named = STRATEGIES.map(|strategy| operators.remove(&strategy));
        let [Some(less), Some(equal), Some(at_least), Some(greater)] = named else {
            continue;
        };
        let ordering = Ordering {
            less,
            equal,
            at_least,
            greater,
        };
        let all = [
            &ordering.less,
            &ordering.equal,
            &ordering.at_least,
            &ordering.greater,
        ];
        if all.iter().all(|operator| nameable(&operator.name)) {
            orderings.insert(column, ordering);
        }
    }
    orderings
}

/// Whether `name` is an operator's name a statement may hold as it stands: of 1 to 63 bytes, each
/// a character Postgres lets an operator's name hold, and none of them `--` or `/*`, which start a
/// comment in a statement, as `CREATE OPERATOR` refuses them; only a catalog written by hand holds
/// such a name.
fn nameable(name: &str) -> bool {
    (1..=63).contains(&name.len())
        && name
            .bytes()
            .all(|byte| b"+-*/<>=~!@#%^&|`?".contains(&byte))
        && !name.contains("--")
        && !name.contains("/*")
}
