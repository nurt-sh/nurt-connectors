# ADR 0001: The Postgres dialect and what the destination declares

Status: accepted, 2026-12-04.

## Context

The engine's SQL planner, `sqlgen`, plans every statement a SQL destination runs through a
`SqlDialect`: the catalog, the fence, staging, publishing and merges. The Postgres destination
writes that dialect, declares what it stores as `Capabilities`, and shares one table of native
column types between the statements that declare columns and the binary `COPY` that fills and
reads them.

Three choices are not forced by Postgres:

- which column type a JSON value lands in, `jsonb` or `json`;
- how a column's type is read back, since the planner copies a type into the tables it derives
  only as the dialect renders it, never as the database reports it;
- how the catalog queries name things, since no statement may carry text the database or the host
  chose (the engine's ADR 0049).

## Decision

**A JSON column is `jsonb` by default, and the configuration's `json` field (`"jsonb"` or
`"json"`) selects the other.** The engine compares what a destination stores by what a JSON value
means, not by its text:

- `nurt-testkit/src/canon.rs:136-150` turns a JSON value into `Canon`, whose objects are a
  `BTreeMap` (`canon.rs:36`): key order, whitespace and duplicate keys are not part of what is
  compared, and numbers are compared as exact decimals. The differential of the lowering and the
  simulation's oracle (`nurt-sim/src/oracle/tables/cells.rs`) read every stored cell through it,
  and `canon::storage` (`canon.rs:242-249`) is what says a destination with a JSON type stores
  `Json` as it.
- Destination certification stages no JSON value at all: its rows are an `Int64` and a nullable
  `Utf8` (`nurt-connector/src/testing/destination/rows.rs:27-34, 55-57`), and its widenings
  between kinds name no JSON type (`widenings.rs:123`). No certification code compares JSON
  texts a destination reads back, so none can require the text to be kept.
- A JSON column crosses Arrow as `Utf8` with the `arrow.json` extension
  (`nurt-connector/src/types/arrow.rs:56-59`), so a reader that does compare text gets text from
  `json` and a normalized text from `jsonb`, equal in meaning.

Two texts of one meaning (`{"a":1,"b":2}` and `{ "b": 2, "a": 1 }`) compare equal, so the default
is `jsonb`. A pipeline that must keep the text of each value exactly selects `json`.

`jsonb` refuses what it cannot hold: a string with the escape `\u0000`, and a number past
numeric's range, where the engine's reader takes an exponent of up to 18 digits. The writer
refuses the first with `nurt_connector`'s code `text_unstorable` and the second with its
`value_out_of_range`, and names no value. `json` stores both.

**The native type table is one `const` table.** A type is named as Postgres's `format_type`
prints it, so what a catalog query reads back and what the dialect declares compare like with
like. The table is read in both directions: a logical type to the type a column is declared with,
and what `format_type` printed to a native type. `Native` carries what binary `COPY` needs to
know about a column: its type, and a numeric's precision and scale. It carries no time unit,
because Postgres stores time and timestamp as microseconds whatever the unit the column came
from, and the Arrow batch says the unit of its own values. `json` and `jsonb` are two native
types, since their binary forms differ.

A type is native where Postgres stores the values of it:

- a decimal of any precision and scale the engine allows is `numeric(p,s)`;
- a time of any unit is `time without time zone` and a timestamp of any unit and no zone is
  `timestamp without time zone`; Postgres keeps microseconds, so a value exact to the microsecond
  is stored as itself, and a finer one is refused where it is written, as a `Data` error coded
  `nurt_connector`'s `value_unrepresentable`;
- a timestamp with the zone `UTC` is `timestamp with time zone`; any other zone is not native,
  because the column would lose it. The planner refuses it, before any row, as `Unsupported` with
  the engine's message that the destination does not store the type; that message names the type,
  zone included, and not the column;
- `Null`, `Duration`, structs and lists are not native.

The engine's capabilities declare a kind, not its parameters, so the engine cannot lower a zone
other than `UTC` to text for this destination.

**A type read back is understood as written.** `declares` parses what `format_type` printed,
parameters included, and answers the table's own rendering or nothing. `json` and `jsonb` are
both declared whichever is the default, since a table made under the other setting keeps its
columns.

**A column holds what fits it.** `holds` says whether a column declared as `declared` holds every
value of a logical type, and the planner reads it to leave a column alone: a type holds itself;
`smallint` fits `integer`, which fits `bigint`; `real` fits `double precision`; `numeric(p,s)`
holds `numeric(p2,s2)` where `s >= s2` and `p - s >= p2 - s2`; and `json` and `jsonb` each hold
a JSON value. A create or a widen to a type narrower than the column plans nothing, so a column
is never narrowed or rounded, and switching the JSON setting does not conflict with the columns
that exist. The encoder takes a column's native type from what the catalog reports for it, not
from the logical type of the data.

**Widening names a statement only for the targets that widen exactly.** `SqlDialect::widen` is
given the target type and not the column's current one, so the dialect answers
`ALTER TABLE … ALTER COLUMN … TYPE …` only for a target some native type widens to without
changing a value: `integer`, `bigint`, `double precision` and `numeric(p,s)`; and only for a
rendering the dialect itself declares. The pairs are the capabilities': `smallint` to `integer` or
`bigint`, `integer` to `bigint`, `real` to `double precision`, and `numeric(p,s)` to
`numeric(p2,s2)` where `s2 >= s` and `p2 - s2 >= p - s`; and `Int8` to `Int16`, which are both
`smallint` and so change nothing.

The dialect cannot check the pair rule, since it is not given the column's current type. It does
not need to for committed data: a commit records the schema with its rows, so committed rows
always fit the engine's recorded widening from one type to the one above it, and
`ALTER … TYPE <to>` loses none of them, even where a failed attempt left the column widened along
another branch; the staging of a failed epoch is discarded. Passing the current type to `widen`
would let a dialect enforce the rule itself, which the engine does not yet allow.

**Identifiers are kept as given.** Postgres folds an unquoted name, and the planner always quotes,
so names compare as written: `IdentifierCase::Preserve`, up to 63 bytes, any character. The
staging columns are reserved, and so are the prefix the planner keeps and `pg_`, which Postgres
keeps for its own relations, in any ASCII case.

**The catalog queries carry nothing the database chose.** `columns` and `resolves` schema-qualify
every catalog object with `pg_catalog` and bind the table's name as a parameter; a name is never
formatted into a statement. `columns` answers the ordinary or partitioned table of that name in
the current schema, its live columns in order. `resolves` answers every relation and every type of
that name in the current schema, in name order, each once.

## Consequences

- A destination reading a JSON column under `jsonb` gets normalized text back; one that needs the
  exact text sets `json`.
- Changing the JSON setting leaves the columns that exist as they are, and both hold JSON.
- A column whose type the dialect does not declare (a domain, an array, an unconstrained
  `numeric`) is reported by `columns` and refused where the planner would copy it.
- The connector refuses a server whose database does not store text as UTF-8, since a name of 63
  bytes of UTF-8 may exceed Postgres's limit in another encoding.
- A name longer than 63 bytes is reserved, since Postgres would cut it and two names might become
  one. The array type Postgres makes beside a table or a type is not a name `resolves` answers:
  creating a table of its name moves it aside.
