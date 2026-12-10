//! Which types the source orders a key or a cursor by: those it knows the order of, by name, so
//! that the tag of an ordering holds all that orders them.
//!
//! A column is ordered where every type of its tree is, the tree its type's domains, arrays,
//! ranges, multiranges and composites hold. Domains and arrays are walked through: a domain orders
//! as its base, and an array as its element, by the column's own collation, which the tag holds.
//! Every other type of the tree is ordered where it is one of these:
//! - a collatable type of `pg_catalog` at the top of the tree that [`COLLATED`] names, as `text`:
//!   the column's collation, which the tag holds, orders it;
//! - `citext`, of its extension, at the top of the tree of a column of the database's default
//!   collation: it lower-cases its strings by that default, and orders them by the column's, so
//!   the tag holds both only where they are one;
//! - a range of `pg_catalog` [`RANGES`] names, or a multirange [`MULTIRANGES`] names, whose
//!   subtype the tree holds too, which must be ordered itself;
//! - a type of `pg_catalog` [`ORDERED`] names, whose order hangs on its values alone.
//!
//! Any other is read whole as a key, and refused as a cursor, as [`Order`] names why: one of
//! `pg_catalog` the lists do not name, as a range or another type a later major adds, until it is
//! named; one of the server's internals; `jsonb`, which compares its strings by the database's
//! default collation; `citext` of another collation; `money`, whose text follows the server's
//! `lc_monetary`; a composite, an enum, and a range, a multirange or any other type outside
//! `pg_catalog`, whose definition orders it and can change under its name; and a collatable type
//! below a range, a multirange or a composite, whose collation the column's does not carry.

#[cfg(test)]
mod tests;

use crate::types::Order;

/// The schema of the system's own types.
const CATALOG: &str = "pg_catalog";

/// The types of `pg_catalog` that take no collation and order by their values alone, by name.
pub(crate) const ORDERED: [&str; 29] = [
    "bit",
    "bool",
    "bytea",
    "char",
    "cidr",
    "date",
    "float4",
    "float8",
    "inet",
    "int2",
    "int4",
    "int8",
    "interval",
    "macaddr",
    "macaddr8",
    "numeric",
    "oid",
    "oid8",
    "pg_lsn",
    "tid",
    "time",
    "timestamp",
    "timestamptz",
    "timetz",
    "tsquery",
    "tsvector",
    "uuid",
    "varbit",
    "xid8",
];

/// The ranges of `pg_catalog`, by name: each compares its subtype, a type [`ORDERED`] names, by
/// that subtype's default btree ordering, under no collation, so that it orders by its values
/// alone.
pub(crate) const RANGES: [&str; 6] = [
    "daterange",
    "int4range",
    "int8range",
    "numrange",
    "tsrange",
    "tstzrange",
];

/// The multiranges of `pg_catalog`, by name: each is of a range [`RANGES`] names, and orders as
/// its ranges do.
pub(crate) const MULTIRANGES: [&str; 6] = [
    "datemultirange",
    "int4multirange",
    "int8multirange",
    "nummultirange",
    "tsmultirange",
    "tstzmultirange",
];

/// The types of `pg_catalog` that compare their strings by the database's default collation,
/// whatever a column's, by name.
pub(crate) const DEFAULT_COLLATED: [&str; 1] = ["jsonb"];

/// The types of `pg_catalog` whose text follows the server's `lc_monetary`, which no stream's
/// state holds, and under another locale reads back as another value, by name: the source orders
/// none.
pub(crate) const MONETARY: [&str; 1] = ["money"];

/// The collatable types of `pg_catalog` that order by their collation alone, which a column names,
/// by name.
pub(crate) const COLLATED: [&str; 4] = ["bpchar", "name", "text", "varchar"];

/// The collatable types of `pg_catalog` of the server's own internals, as `pg_node_tree` and the
/// planner's statistics, whose form is the server's own, by name: the source orders none.
pub(crate) const INTERNAL: [&str; 6] = [
    "pg_brin_bloom_summary",
    "pg_brin_minmax_multi_summary",
    "pg_dependencies",
    "pg_mcv_list",
    "pg_ndistinct",
    "pg_node_tree",
];

/// The extension, and its type, that lower-cases its strings by the database's default collation
/// before it orders them by a column's.
const CITEXT: &str = "citext";

/// The `typtype` of a composite type.
const COMPOSITE: u8 = b'c';

/// The `typtype` of an enum.
const ENUM: u8 = b'e';

/// The `typtype` of a range.
const RANGE: u8 = b'r';

/// The `typtype` of a multirange.
const MULTIRANGE: u8 = b'm';

/// A type of a column's tree, neither a domain nor an array, which the walk goes through to what
/// they hold.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Node {
    /// The schema the type is in.
    pub schema: String,
    /// The type's name.
    pub name: String,
    /// Its `typtype`.
    pub kind: u8,
    /// Whether it takes a collation.
    pub collatable: bool,
    /// Whether it lies below a range's subtype, a multirange's range or a composite's attribute,
    /// where the column's own collation does not reach.
    pub inside: bool,
    /// The extension it is a member of, as `pg_depend` holds it; empty for none.
    pub extension: String,
}

/// Whether the source orders a column whose tree holds `nodes`, of the database's default collation
/// where `default` says, or why not: the cause given last in [`Order`] of any of them, and
/// [`Order::Unknown`] for none, which no column's tree is.
pub(crate) fn order(nodes: &[Node], default: bool) -> Order {
    nodes
        .iter()
        .map(|node| node.order(default))
        .max()
        .unwrap_or(Order::Unknown)
}

impl Node {
    /// Whether the source orders this type of the tree of a column, of the database's default
    /// collation where `default` says, or why not.
    fn order(&self, default: bool) -> Order {
        let catalog = self.schema == CATALOG;
        if catalog && DEFAULT_COLLATED.contains(&self.name.as_str()) {
            return Order::DefaultCollation;
        }
        if self.collatable {
            return self.collated(catalog, default);
        }
        let name = self.name.as_str();
        match self.kind {
            COMPOSITE | ENUM => Order::Defined,
            _ if !catalog => Order::Defined,
            RANGE if RANGES.contains(&name) => Order::Held,
            MULTIRANGE if MULTIRANGES.contains(&name) => Order::Held,
            _ if MONETARY.contains(&name) => Order::Monetary,
            _ if ORDERED.contains(&name) => Order::Held,
            _ => Order::Unknown,
        }
    }

    /// Whether the source orders this collatable type of the tree of a column, of the database's
    /// default collation where `default` says, the type of `pg_catalog` where `catalog` says.
    ///
    /// `citext` of its extension is told by its membership before its schema, so that one its
    /// extension put in `pg_catalog` is ordered as in any other schema.
    fn collated(&self, catalog: bool, default: bool) -> Order {
        let name = self.name.as_str();
        if self.inside {
            Order::CollationInside
        } else if self.extension == CITEXT && name == CITEXT {
            if default {
                Order::Held
            } else {
                Order::DefaultFolding
            }
        } else if catalog && COLLATED.contains(&name) {
            Order::Held
        } else if catalog && INTERNAL.contains(&name) {
            Order::Internal
        } else if catalog {
            Order::Unknown
        } else {
            Order::Defined
        }
    }
}
