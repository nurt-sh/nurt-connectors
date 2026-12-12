//! The statements discovery runs, each of the system's catalog alone, every value bound.
//!
//! Each names the catalog's relations, functions and types in `pg_catalog`, as the destination's
//! reads of its own catalog do, so no schema a session's `search_path` reaches stands in for one.

use nurt_connector::{ConnectorError, Result, in_quotes};
use tokio_postgres::Row;

use super::ordered::Node;
use crate::types::Collation;

/// Each schema of `$1`, in its order: its name, and whether the role may use it, null where it
/// does not exist.
///
/// The privilege is looked up past the snapshot, so it is null too for a schema the snapshot holds
/// that was dropped since it began: it does not exist either.
pub(super) const SCHEMAS: &str = "\
    SELECT s.name, pg_catalog.has_schema_privilege(n.oid, 'USAGE') \
    FROM pg_catalog.unnest($1::pg_catalog.text[]) WITH ORDINALITY AS s(name, place) \
    LEFT JOIN pg_catalog.pg_namespace n ON n.nspname = s.name \
    ORDER BY s.place";

/// The tables, partitioned tables, views and materialized views of the schemas `$1` names, or of
/// every schema but the system's where it is null, by schema and then name, as their bytes order
/// them.
///
/// Each row holds the relation's oid, schema, name and `relkind`, then whether the role may use
/// its schema and select from it, whether row-level security binds the role on it, whether it is
/// a partition, and whether it holds data, as a materialized view never refreshed does not:
/// discovery leaves out each relation a read could not read whole. The privileges are looked up
/// past the snapshot, and are null for a relation, or a schema, dropped since it began.
pub(super) const RELATIONS: &str = "\
    SELECT c.oid, n.nspname::pg_catalog.text, c.relname::pg_catalog.text, \
        c.relkind::pg_catalog.text, pg_catalog.has_schema_privilege(n.oid, 'USAGE'), \
        pg_catalog.has_table_privilege(c.oid, 'SELECT'), pg_catalog.row_security_active(c.oid), \
        c.relispartition, c.relispopulated \
    FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
    WHERE c.relkind IN ('r', 'p', 'v', 'm') \
        AND CASE WHEN $1::pg_catalog.text[] IS NULL \
            THEN n.nspname !~ '^pg_' AND n.nspname <> 'information_schema' \
            ELSE n.nspname = ANY ($1::pg_catalog.text[]) END \
    ORDER BY n.nspname COLLATE \"C\", c.relname COLLATE \"C\"";

/// Each relation of `$1`, in its order, as it stands: the columns of [`RELATIONS`], then whether
/// it still exists, where the others are null.
pub(super) const STANDING: &str = "\
    SELECT h.oid, n.nspname::pg_catalog.text, c.relname::pg_catalog.text, \
        c.relkind::pg_catalog.text, pg_catalog.has_schema_privilege(n.oid, 'USAGE'), \
        pg_catalog.has_table_privilege(c.oid, 'SELECT'), pg_catalog.row_security_active(c.oid), \
        c.relispartition, c.relispopulated, c.oid IS NOT NULL \
    FROM pg_catalog.unnest($1::pg_catalog.oid[]) WITH ORDINALITY AS h(oid, place) \
    LEFT JOIN pg_catalog.pg_class c ON c.oid = h.oid \
    LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
    ORDER BY h.place";

/// Whether the relation `$1` exists now, past the transaction's snapshot, which still holds a
/// relation dropped since it was taken.
///
/// `has_table_privilege` looks the relation up in the server's cache of the catalog, as a
/// statement's lookup of a name does, which holds each change committed by then, and answers null
/// for an oid no relation has.
pub(super) const EXISTS: &str =
    "SELECT pg_catalog.has_table_privilege($1::pg_catalog.oid, 'SELECT') IS NOT NULL";

/// The columns of the relations `$1` names, by relation and then `attnum`, as the catalog states
/// each.
///
/// Each row holds the column's relation, its name, and its type as `format_type` prints it, a
/// domain resolved through its bases to the first type that is none, with the typmod the
/// innermost domain gives it. Beside it come that type's `typtype`, and whether it is an array.
/// Then three facts about the type's tree, the types below it through domains' bases, arrays'
/// elements and composites' attributes: whether an array lies below its top, whether any type in
/// it has a function cast to `json` or `jsonb`, and whether an array whose output is not
/// `array_out` lies below its top. Then whether the column holds no nulls, and where it stands
/// in the primary key. Then whether the column's own type is a domain. Then its collation, as
/// `attcollation` holds it, a domain's where the column names none of its own: its schema and its
/// name, each quoted where an identifier needs it, or none for a type that takes no collation.
/// Then the resolved type's schema and name, raw, and its typmod. Then what the collation is:
/// its provider, whether it is deterministic, and its locale's fields, `LC_COLLATE`, `LC_CTYPE`,
/// the ICU or builtin locale and the ICU rules; for `default`, OID 100, its database's, from
/// `pg_database`, which is deterministic; for none, nulls. Then what a refusal of the column
/// names: its table's schema and name, and the server's major version. Last, each type of its
/// tree but its domains and arrays, which the walk goes through, as [`super::ordered::Node`] holds
/// it, in six arrays of one length: their schemas, their names, their `typtype`s, whether each
/// takes a collation, whether each lies below a range's subtype, a multirange's range or a
/// composite's attribute, and the extension each is a member of, empty for none. The tree is walked through domains' bases, arrays' elements, ranges'
/// subtypes, multiranges' ranges and composites' attributes; none for a type whose tree holds no
/// type but domains and arrays, which no type's does.
///
/// The locale's columns differ by major: `daticulocale` and `colliculocale` on 15 and 16 are
/// `datlocale` and `colllocale` from 17, and the ICU rules come in 16. Each row is read as JSON,
/// `to_jsonb`, so one statement reads whichever columns the server has, and a field it lacks is
/// null.
///
/// A column holds no nulls where the catalog marks it so and no not-null constraint of it is
/// unvalidated: on Postgres 18 and later, a constraint added `NOT VALID` marks its column while
/// rows that hold a null may stand, and before 18 the catalog holds no such constraint. A
/// domain's own `NOT NULL` is not counted, as a column of the domain can still read null.
///
/// The primary key is a valid one alone: a primary key added to a partitioned table `ONLY` is not
/// valid until each partition has its index, and its rows may repeat it until then.
///
/// The walk of a type's tree starts once at each type the columns have, and keeps each type
/// below it once with whether it lies below the top, `UNION` and not `UNION ALL`, so it reads a
/// type once however many columns, or paths of one type, lead to it. The walk of its order does so
/// too, through ranges and multiranges besides, apart from the tree's, whose facts tell how a value
/// is read, which a range's subtype does not change.
pub(super) const COLUMNS: &str = "\
    WITH RECURSIVE attributes AS ( \
        SELECT a.attrelid, a.attnum, a.attname::pg_catalog.text, a.atttypid, a.atttypmod, \
            a.attcollation, \
            a.attnotnull AND NOT EXISTS ( \
                SELECT 1 FROM pg_catalog.pg_constraint k \
                WHERE k.conrelid = a.attrelid AND k.contype = 'n' AND NOT k.convalidated \
                    AND a.attnum = ANY (k.conkey)) AS not_null, \
            (SELECT p.place FROM pg_catalog.pg_index i \
                CROSS JOIN LATERAL pg_catalog.generate_series(0, i.indnkeyatts - 1) \
                    AS p(place) \
                WHERE i.indrelid = a.attrelid AND i.indisprimary AND i.indisvalid \
                    AND i.indkey[p.place] = a.attnum) AS key_place \
        FROM pg_catalog.pg_attribute a \
        WHERE a.attrelid = ANY ($1::pg_catalog.oid[]) AND a.attnum > 0 AND NOT a.attisdropped \
    ), \
    resolved(root, rootmod, type, typmod, depth) AS ( \
        SELECT DISTINCT atttypid, atttypmod, atttypid, atttypmod, 0 FROM attributes \
        UNION ALL \
        SELECT r.root, r.rootmod, d.typbasetype, d.typtypmod, r.depth + 1 FROM resolved r \
        JOIN pg_catalog.pg_type d ON d.oid = r.type WHERE d.typtype = 'd' \
    ), \
    base AS ( \
        SELECT DISTINCT ON (root, rootmod) root, rootmod, type, typmod FROM resolved \
        ORDER BY root, rootmod, depth DESC \
    ), \
    tree(root, type, nested) AS ( \
        SELECT DISTINCT atttypid, atttypid, false FROM attributes \
        UNION \
        SELECT tree.root, below.type, tree.nested OR below.deeper FROM tree \
        JOIN pg_catalog.pg_type t ON t.oid = tree.type \
        CROSS JOIN LATERAL ( \
            SELECT t.typbasetype, false WHERE t.typtype = 'd' \
            UNION ALL \
            SELECT t.typelem, true WHERE t.typelem <> 0 \
                AND t.typsubscript = 'pg_catalog.array_subscript_handler'::pg_catalog.regproc \
            UNION ALL \
            SELECT e.atttypid, true FROM pg_catalog.pg_attribute e WHERE t.typtype = 'c' \
                AND e.attrelid = t.typrelid AND e.attnum > 0 AND NOT e.attisdropped \
        ) AS below(type, deeper) \
    ), \
    shape AS ( \
        SELECT tree.root, \
            pg_catalog.bool_or(tree.nested AND n.typelem <> 0 \
                AND n.typsubscript = 'pg_catalog.array_subscript_handler'::pg_catalog.regproc) \
                AS nests_array, \
            pg_catalog.bool_or(EXISTS (SELECT 1 FROM pg_catalog.pg_cast j \
                WHERE j.castsource = tree.type \
                AND j.casttarget IN ('pg_catalog.json'::pg_catalog.regtype, \
                    'pg_catalog.jsonb'::pg_catalog.regtype) \
                AND j.castmethod = 'f')) AS casts_to_json, \
            pg_catalog.bool_or(tree.nested AND n.typelem <> 0 \
                AND n.typsubscript = 'pg_catalog.array_subscript_handler'::pg_catalog.regproc \
                AND n.typoutput <> 'pg_catalog.array_out'::pg_catalog.regproc) AS nests_vector \
        FROM tree JOIN pg_catalog.pg_type n ON n.oid = tree.type \
        GROUP BY tree.root \
    ), \
    walked(root, type, inside) AS ( \
        SELECT DISTINCT atttypid, atttypid, false FROM attributes \
        UNION \
        SELECT walked.root, below.type, walked.inside OR below.inside FROM walked \
        JOIN pg_catalog.pg_type t ON t.oid = walked.type \
        CROSS JOIN LATERAL ( \
            SELECT t.typbasetype, false WHERE t.typtype = 'd' \
            UNION ALL \
            SELECT t.typelem, false WHERE t.typelem <> 0 \
                AND t.typsubscript = 'pg_catalog.array_subscript_handler'::pg_catalog.regproc \
            UNION ALL \
            SELECT g.rngsubtype, true FROM pg_catalog.pg_range g WHERE g.rngtypid = t.oid \
            UNION ALL \
            SELECT g.rngtypid, true FROM pg_catalog.pg_range g WHERE g.rngmultitypid = t.oid \
            UNION ALL \
            SELECT e.atttypid, true FROM pg_catalog.pg_attribute e WHERE t.typtype = 'c' \
                AND e.attrelid = t.typrelid AND e.attnum > 0 AND NOT e.attisdropped \
        ) AS below(type, inside) \
    ), \
    nodes AS ( \
        SELECT walked.root, \
            pg_catalog.array_agg(n.nspname::pg_catalog.text ORDER BY walked.type, walked.inside) \
                AS schemas, \
            pg_catalog.array_agg(t.typname::pg_catalog.text ORDER BY walked.type, walked.inside) \
                AS names, \
            pg_catalog.array_agg(t.typtype::pg_catalog.text ORDER BY walked.type, walked.inside) \
                AS kinds, \
            pg_catalog.array_agg(t.typcollation <> 0 ORDER BY walked.type, walked.inside) \
                AS collatable, \
            pg_catalog.array_agg(walked.inside ORDER BY walked.type, walked.inside) AS inside, \
            pg_catalog.array_agg(COALESCE((SELECT x.extname::pg_catalog.text \
                FROM pg_catalog.pg_depend e \
                JOIN pg_catalog.pg_extension x ON x.oid = e.refobjid \
                WHERE e.classid = 'pg_catalog.pg_type'::pg_catalog.regclass AND e.objid = t.oid \
                    AND e.refclassid = 'pg_catalog.pg_extension'::pg_catalog.regclass \
                    AND e.deptype = 'e'), '') ORDER BY walked.type, walked.inside) AS extensions \
        FROM walked \
        JOIN pg_catalog.pg_type t ON t.oid = walked.type \
        JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace \
        WHERE t.typtype <> 'd' AND NOT (t.typelem <> 0 \
            AND t.typsubscript = 'pg_catalog.array_subscript_handler'::pg_catalog.regproc) \
        GROUP BY walked.root \
    ) \
    SELECT c.attrelid, c.attname, pg_catalog.format_type(b.type, b.typmod), \
        t.typtype::pg_catalog.text, t.typelem <> 0 \
            AND t.typsubscript = 'pg_catalog.array_subscript_handler'::pg_catalog.regproc, \
        s.nests_array, s.casts_to_json, s.nests_vector, c.not_null, c.key_place, \
        o.typtype = 'd', \
        (SELECT pg_catalog.quote_ident(n.nspname) || '.' || pg_catalog.quote_ident(l.collname) \
            FROM pg_catalog.pg_collation l \
            JOIN pg_catalog.pg_namespace n ON n.oid = l.collnamespace \
            WHERE l.oid = c.attcollation), \
        tn.nspname::pg_catalog.text, t.typname::pg_catalog.text, b.typmod, \
        coll.provider, coll.deterministic, coll.collate, coll.ctype, coll.locale, coll.rules, \
        rn.nspname::pg_catalog.text, r.relname::pg_catalog.text, \
        pg_catalog.current_setting('server_version_num')::pg_catalog.int4 / 10000, \
        w.schemas, w.names, w.kinds, w.collatable, w.inside, w.extensions \
    FROM attributes c \
    JOIN pg_catalog.pg_class r ON r.oid = c.attrelid \
    JOIN pg_catalog.pg_namespace rn ON rn.oid = r.relnamespace \
    JOIN base b ON b.root = c.atttypid AND b.rootmod = c.atttypmod \
    JOIN pg_catalog.pg_type t ON t.oid = b.type \
    JOIN pg_catalog.pg_namespace tn ON tn.oid = t.typnamespace \
    JOIN pg_catalog.pg_type o ON o.oid = c.atttypid \
    JOIN shape s ON s.root = c.atttypid \
    LEFT JOIN nodes w ON w.root = c.atttypid \
    LEFT JOIN LATERAL ( \
        SELECT j ->> 'collprovider' AS provider, j ->> 'collisdeterministic' AS deterministic, \
            j ->> 'collcollate' AS collate, j ->> 'collctype' AS ctype, \
            COALESCE(j ->> 'colllocale', j ->> 'colliculocale') AS locale, \
            j ->> 'collicurules' AS rules \
        FROM pg_catalog.pg_collation l CROSS JOIN LATERAL pg_catalog.to_jsonb(l) AS j \
        WHERE l.oid = c.attcollation AND l.oid <> 100 \
        UNION ALL \
        SELECT j ->> 'datlocprovider', 'true', j ->> 'datcollate', j ->> 'datctype', \
            COALESCE(j ->> 'datlocale', j ->> 'daticulocale'), j ->> 'daticurules' \
        FROM pg_catalog.pg_database d CROSS JOIN LATERAL pg_catalog.to_jsonb(d) AS j \
        WHERE c.attcollation = 100 AND d.datname = pg_catalog.current_database() \
    ) AS coll ON true \
    ORDER BY c.attrelid, c.attnum";

/// What a row of [`COLUMNS`] holds of its column's collation, each field none where the row holds
/// a null, and what a refusal of it names.
#[derive(Debug, Default)]
pub(super) struct Collated {
    /// The schema of the column's table.
    pub schema: String,
    /// The column's table.
    pub table: String,
    /// The column's name.
    pub column: String,
    /// The server's major version.
    pub major: i32,
    /// The collation's schema and name, each quoted where an identifier needs it; none for a type
    /// that takes no collation.
    pub name: Option<String>,
    /// What the collation is, in its order: its provider, whether it is deterministic, `LC_COLLATE`,
    /// `LC_CTYPE`, its locale and its ICU rules.
    pub fields: [Option<String>; 6],
}

impl Collated {
    /// What `row`, a row of [`COLUMNS`], holds of its column's collation, or the driver's refusal
    /// of a value of it.
    pub(super) fn of(row: &Row) -> Result<Self, tokio_postgres::Error> {
        let [provider, deterministic, collate, ctype, locale, rules] =
            [15, 16, 17, 18, 19, 20].map(|index| row.try_get(index));
        Ok(Self {
            schema: row.try_get(21)?,
            table: row.try_get(22)?,
            column: row.try_get(1)?,
            major: row.try_get(23)?,
            name: row.try_get(11)?,
            fields: [provider?, deterministic?, collate?, ctype?, locale?, rules?],
        })
    }

    /// The collation the column has, by name and by what it is; none for a type that takes no
    /// collation, which names none.
    ///
    /// `LC_COLLATE` and `LC_CTYPE` are held for libc's provider alone, and empty for ICU's and the
    /// builtin one's, which order by their locale whatever libc locale a database gives them beside
    /// it, and for whose named collations `pg_collation` holds none: so a database's `default` of
    /// one of them is the named collation of its locale.
    ///
    /// A collation whose provider the row holds no value of, as Postgres 14's catalog holds none of
    /// the database's default, or a later major's that names its column otherwise, is refused as
    /// `Internal`, naming the column, its table and the server's major: never taken as none, which
    /// would tag and check the column as one of no collation, whatever orders it.
    pub(super) fn collation(self) -> Result<Option<Collation>> {
        let [provider, deterministic, collate, ctype, locale, rules] = self.fields;
        let Some(name) = self.name else {
            return Ok(None);
        };
        let Some(provider) = provider else {
            return Err(ConnectorError::internal(format!(
                "the column {} of {} is of the collation {name}, whose provider the catalog of \
                 this server, of Postgres {}, does not hold where the source reads it: the source \
                 reads Postgres 15 to 19",
                in_quotes(&self.column),
                super::named(&self.schema, &self.table),
                self.major
            )));
        };
        let libc = |field: Option<String>| field.filter(|_| provider == "c").unwrap_or_default();
        Ok(Some(Collation {
            deterministic: deterministic.as_deref() == Some("true"),
            collate: libc(collate),
            ctype: libc(ctype),
            locale: locale.unwrap_or_default(),
            rules: rules.unwrap_or_default(),
            name,
            provider,
        }))
    }
}

/// The types of the tree of the column `row` of [`COLUMNS`] states, but its domains and
/// arrays: none where the row holds none; or the driver's refusal of a value of it.
pub(super) fn nodes(row: &Row) -> Result<Vec<Node>, tokio_postgres::Error> {
    let schemas: Vec<String> = row.try_get::<_, Option<_>>(24)?.unwrap_or_default();
    let names: Vec<String> = row.try_get::<_, Option<_>>(25)?.unwrap_or_default();
    let kinds: Vec<String> = row.try_get::<_, Option<_>>(26)?.unwrap_or_default();
    let collatable: Vec<bool> = row.try_get::<_, Option<_>>(27)?.unwrap_or_default();
    let inside: Vec<bool> = row.try_get::<_, Option<_>>(28)?.unwrap_or_default();
    let extensions: Vec<String> = row.try_get::<_, Option<_>>(29)?.unwrap_or_default();
    let mut nodes = Vec::with_capacity(names.len());
    let types = schemas.into_iter().zip(names).zip(kinds);
    let facts = collatable.into_iter().zip(inside).zip(extensions);
    for (((schema, name), kind), ((collatable, inside), extension)) in types.zip(facts) {
        nodes.push(Node {
            schema,
            name,
            kind: kind.bytes().next().unwrap_or_default(),
            collatable,
            inside,
            extension,
        });
    }
    Ok(nodes)
}
