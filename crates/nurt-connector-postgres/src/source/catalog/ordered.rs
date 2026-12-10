//! Which types the source orders a key or a cursor by: those it knows the order of, by name, so
//! that the tag of an ordering holds all that orders them.
//!
//! A column is ordered where every type of its tree is, the tree its type's domains, arrays,
//! ranges, multiranges and composites hold. Domains and arrays are walked through: a domain orders
//! as its base, and an array as its element, by the column's own collation, which the tag holds.
//! Every other type of the tree is ordered where it is one of these:
//! - a collatable type at the top of the tree, of any schema, as `text` and `citext`: the column's
//!   collation, which the tag holds, orders it;
//! - a range or a multirange of `pg_catalog`, whose subtype the tree holds too;
//! - a type of `pg_catalog` [`ORDERED`] names, whose order hangs on its values alone.
//!
//! Any other is read whole as a key, and refused as a cursor: one a later major adds, until it is
//! named; `jsonb`, which compares its strings by the database's default collation; a composite, an
//! enum, a range or multirange outside `pg_catalog` and any other type outside `pg_catalog`, whose
//! definition orders it and can change under its name; and a collatable type below a range, a
//! multirange or a composite, whose collation the column's does not carry.

#[cfg(test)]
mod tests;

use crate::types::Order;

/// The schema of the system's own types.
const CATALOG: &str = "pg_catalog";

/// The types of `pg_catalog` that take no collation and order by their values alone, by name.
pub(crate) const ORDERED: [&str; 30] = [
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
    "money",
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

/// The types of `pg_catalog` that compare their strings by the database's default collation,
/// whatever a column's, by name.
pub(crate) const DEFAULT_COLLATED: [&str; 1] = ["jsonb"];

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
}

/// Whether the source orders a column whose tree holds `nodes`, or why not: the cause given last
/// in [`Order`] of any of them, and [`Order::Unknown`] for none, which no column's tree is.
pub(crate) fn order(nodes: &[Node]) -> Order {
    nodes
        .iter()
        .map(Node::order)
        .max()
        .unwrap_or(Order::Unknown)
}

impl Node {
    /// Whether the source orders this type of a column's tree, or why not.
    fn order(&self) -> Order {
        let catalog = self.schema == CATALOG;
        if catalog && DEFAULT_COLLATED.contains(&self.name.as_str()) {
            return Order::DefaultCollation;
        }
        if self.collatable {
            return if self.inside {
                Order::CollationInside
            } else {
                Order::Held
            };
        }
        match self.kind {
            COMPOSITE | ENUM => Order::Defined,
            RANGE | MULTIRANGE if catalog => Order::Held,
            _ if !catalog => Order::Defined,
            _ if ORDERED.contains(&self.name.as_str()) => Order::Held,
            _ => Order::Unknown,
        }
    }
}
