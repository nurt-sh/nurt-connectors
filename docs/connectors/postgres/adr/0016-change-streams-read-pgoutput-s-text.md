# ADR 0016: Change streams read pgoutput's text

Status: accepted, 2026-12-15.

## Context

A table read by changes lands each value as a queried read of the same table lands it, the same
type and the same value, in a change stream's snapshot as in its changes. A queried read lands a
column by its reading in [the type table](../types.md#reading-a-table): a native type by its
binary form; another by its text, its type's output, as `format('%s', …)` gives it; an array or a
composite as JSON, through the server's own `to_json`, an array counting from a bound other than
1 refused; and a column `as_text` lists as its text.

`pgoutput` protocol 1 sends a changed row's values as their types' output text, or, asked with
`binary 'true'`, as their send functions' bytes. On Postgres 15 to 19 alike, under binary:

- every column `as_text` lists, or a queried read takes by its output, arrives as its send
  function's bytes: `money` as a bare count of units, with no scale and no currency, and
  `infinity`, `NaN` and an array counting from 0 likewise;
- a top-level column of a type with no send function, as `aclitem`, still arrives as text;
- an array or a composite of such a type fails the walsender, `42883`, at the same row on every
  restart, as the slot never moves past it.

The walsender prints its text under its session's settings as a plain session prints under its
own: it takes the database's, the role's and the role-in-database defaults, `lc_monetary`,
`DateStyle` and `TimeZone` among them, and startup options override them.

An array's text is `array_out`'s, and a composite's `record_out`'s. Two ways reach the queried
read's JSON from it:

- the decoder renders the text as `to_json` would, each element and field by its type, the types
  read from the catalog; or
- a side session converts it: the text bound as a parameter of the column's type and run through
  the queried read's own expression, a batch's values in one statement.

Each was measured against the queried read's own expression on Postgres 15 to 19: arrays,
composites and their nestings of the 58 element types the type table reads, domains among them,
290,000 drawn values a major, 1.45 million in all, and 62 or 63 written by hand. The decoder
agreed with the queried read on every value, at 1 to 7 µs a value in process. The side session:

- loses a leading newline of an `xml` value, as `xml`'s output, then input, then output is not
  the identity;
- refuses a content fragment of `xml` where the role's `xmloption` is `document`;
- refuses a value the table holds once an enum label it holds is renamed (`22P02`), or once a
  domain gains a check, `NOT VALID`, the value fails (`23514`), and its error quotes the value, to
  the client and in the server's log;
- costs a round trip a batch, beside 3 to 21 µs a value at a thousand values a batch.

A composite defeats both. `pgoutput` prints a composite as its type was at the change, its fields
by position, while the catalog shows the type only as it is now, and no message marks an
`ALTER TYPE`: no Relation or Type message follows one, and a Type message carries a type's oid
and name alone. After `ADD` or `DROP ATTRIBUTE`, a value written before has a field count the
catalog's differs from. After a `RENAME ATTRIBUTE`, or a `DROP` then an `ADD` of as many fields,
both put values under the wrong names, silently. A field changes its type only by such a `DROP`
and `ADD`, as Postgres refuses `ALTER ATTRIBUTE … TYPE` while a column uses the type. The same
holds of a composite in an array, under a domain, or nested in another.

A top-level `money` is the snapshot's number, its text read back by `::numeric::text` under the
session's `lc_monetary`. A side session's `$1::money::numeric::text`, its parameter bound as text,
gives the same number under the same `lc_monetary`: for 2,000 drawn values in each of five cases,
of currencies of 0, 2 and 3 decimals set by the database, the role or both, the least and the
greatest amount among them. Inside an array or a composite, `to_json` lands `money` as its text, a
JSON string.

An enum's label prints as it was at the change, at the top of a value and inside one; a snapshot
read after a `RENAME VALUE` prints the new label.

## Decision

**Change streams read `pgoutput` protocol 1's text, never its binary form,** set as every
session of the source is set: the settings that shape a value's text reach the walsender as its
startup options ([ADR 0010](0010-key-ranges-carry-their-bounds.md)), and `lc_monetary` is left to
the role's and the database's defaults, as every session leaves it, so `money` prints alike in
both phases. Binary would send each column a queried read takes by its output as bytes only its
type's own code could print as text, `money` without its scale among them, and a type with no
send function, in an array or a composite, would stop the stream for good. Text needs no type's
code but the server's.

**A value is read from its text by its column's reading,** as a queried read lands it: a native
type by its text form under those settings; a column the type table reads as text, or one
`as_text` lists, as that text, which equals the queried read's `format('%s', …)`.

**An array the type table reads as JSON, with no composite anywhere in its type, is made JSON by
the decoder, as `to_json` makes it.** The decoder parses `array_out`'s text by its element's delimiter, each dimension a nested
JSON array, and renders each element by its base type, its domains looked through, as `to_json`
sorts types: `true` and `false`; numbers bare where their text is a JSON number, else strings; a
`timestamp`'s and a `timestamptz`'s text with `T` between its date and its time, and a
`timestamptz`'s offset of hours given its minutes; `json` and `jsonb` as their text, verbatim;
every other type as a JSON string of its text, escaped as `to_json` escapes. An array whose text
names its bounds is refused, `value_unrepresentable`, as the queried read refuses it. An array's
type is the one its Relation message names, never the table's column as it is now, and a type the
catalog no longer has is refused. The side session is not taken for arrays: it is wrong for
`xml`, depends on input settings the walsender's text does not, refuses values the table holds
while quoting them, and costs a round trip a batch.

**A top-level `money` is made its number by a side session,** `$1::money::numeric::text`, its
parameter bound as text, a batch's values in one statement, on a session set as every session of
the source is, so under the `lc_monetary` the walsender printed it under; of its errors, only the
SQLSTATE is kept. `money` in an array lands as its text, a JSON string, in both phases.

**A column whose type holds a composite anywhere is refused, unless `as_text` lists it.** A
composite column, an array of composites, a domain over a composite or over an array of one, and
a composite or an array nested in either: each is refused with a typed `Config` error,
`as_text_required`, naming the column. Listed in `as_text`, it lands its text, in the snapshot as
in the changes. The refusal is made where the stream is planned, and again on every Relation
message the stream is sent, so a column altered to such a type mid-stream never reaches a
decoder with no rule for it. A composite's fields go by position in the stream, and nothing in it
marks an `ALTER TYPE` that renames or replaces one, so neither the decoder nor a side session
could name them as they were at the change: each would land values under the wrong names, in
silence. Its text, positional and self-contained, is exact against the change.

**What "the same type and value" leaves out:**

- an enum label renamed between a change and a snapshot lands as it was at the change, where the
  snapshot reads the new one;
- a composite lands its text in a change stream, where a queried read of its table lands JSON.

**A guard of composites' shapes is later work, not decided here.** It would keep composites'
JSON: read the shape of each composite type in a stream's columns, its attributes by number with
their names, their types, whether each is dropped, and their `xmin`, at the snapshot's point, in
its transaction; carry the shapes in the stream's cursor; compare them with the catalog after each
batch's messages and at every plan; and refuse the stream, naming the column and its type, once
the catalog's shape moves. Read again after each `ALTER TYPE` measured, the shape moved for every
one Postgres took and stood for the one it refused. Still unmeasured are its read inside the
snapshot's transaction, its cost a batch, and what `VACUUM FREEZE`, `VACUUM FULL` and a
`pg_upgrade` that carries slots, from 17, do to the catalog's `xmin`. As no message places the
`ALTER` in the log, its refusal would repeat at every restart until the stream is reset or the
column listed in `as_text`. Taking it later adds to this decision and undoes none of it: a column
listed in `as_text` keeps its text, and one refused now would land JSON.

## Consequences

- A table lands alike read by query and by changes, but for the two cases above, which the type
  table names: a composite column needs `as_text` in a change stream.
- Arrays are made JSON by the decoder's code, held to the server's `to_json` by drawn values on
  every major the source supports, so a later major whose output functions or `to_json` print
  otherwise is found there, as Postgres 19 zero-pads `pg_lsn` alike in its text and in
  `to_json`.
- A stream costs a round trip a batch only for a top-level `money` column.
- No value of a type without a send function stops a stream.
- The snapshot reads the catalog as it is at its read, not at its point. With composites read as
  text, that matters only for an enum label renamed between, which lands as the read finds it.
