# Types

How each logical type of the engine lands in a Postgres table, and the values the destination
refuses. A source's Arrow types reach the destination as the engine's logical types, named here
as the engine's documents and errors name them. A column type is named as Postgres's
`format_type` prints it, which is how `\d` shows it.

A test, `the_type_table_in_the_guide_is_the_code_s`, fails where this page differs from the code:
it renders the type table from the connector's type table, `types.rs`, and checks the table of
refused values against the text it keeps of each refusal, with the code the connector refuses it
with.

## The type table

| Logical type | Column type | Values |
|---|---|---|
| `null` | None | Nulls, in a column another type made |
| `bool` | `boolean` | Themselves |
| `int8` | `smallint` | Themselves |
| `int16` | `smallint` | Themselves |
| `int32` | `integer` | Themselves |
| `int64` | `bigint` | Themselves |
| `float32` | `real` | Themselves |
| `float64` | `double precision` | Themselves |
| `decimal(10, 2)` | `numeric(10,2)` | Themselves |
| `utf8` | `text` | Themselves |
| `binary` | `bytea` | Themselves |
| `uuid` | `uuid` | Themselves |
| `json` | `jsonb`, or `json` where `json` is `json` | Themselves |
| `date` | `date` | Themselves |
| `time(Microsecond)` | `time without time zone` | Themselves |
| `timestamp(Microsecond)` | `timestamp without time zone` | Themselves |
| `timestamp(Microsecond, UTC)` | `timestamp with time zone` | Themselves |
| `timestamp(Microsecond, Europe/Warsaw)` | None | None: the pipeline is refused before any row, as `Unsupported` |
| `duration(Microsecond)` | `text` | Each as the text the engine writes of it |
| `struct<id: int64>` | `jsonb`, or `json` where `json` is `json` | Each as the JSON the engine writes of it |
| `list<int64>` | `jsonb`, or `json` where `json` is `json` | Each as the JSON the engine writes of it |

- **Every unit alike.** A time, a timestamp and a duration land alike in every unit, from seconds
  to nanoseconds. Postgres keeps microseconds: a value exact to the microsecond is stored as
  itself, and a finer one is refused, never rounded. The batch says the unit of its own values,
  so a column holds values of any unit.
- **Every decimal.** A decimal of any precision and scale the engine allows, up to 76 digits,
  lands as `numeric` of that precision and scale, which holds its every value. A `numeric`
  declared without them is not one the destination declares; a table that holds one is refused
  where the engine would copy its type.
- **Integers.** Postgres has no one-byte integer, so `int8` lands as `smallint`, as `int16` does.
- **Zones.** A timestamp in `UTC` lands as `timestamp with time zone`, an instant. One in any
  other zone would lose its zone in that column, so the destination does not store it: the
  engine refuses the pipeline before any row, with a message that names the type and its zone.
- **JSON.** The configuration's `json` chooses the column type JSON lands in. `jsonb`, the
  default, is what queries and indexes use: it stores a document's meaning, not its text, so key
  order, spacing and a repeated key are not kept, and the engine compares what it stores by
  meaning. `json` keeps each document's text exactly. A column of either holds JSON of the
  other's, so changing the setting leaves the columns that exist alone.
- **Lists and structs** land as JSON, not as Postgres arrays or composite types: the engine's
  capabilities say whether a destination stores lists, not which lists, and an array holds only
  rectangular lists of scalars. A stream normalized by the pipeline lands its nested lists in
  child tables instead, each row a value of its own.
- **Durations** land as the engine's ISO 8601 text of each, as `PT0S` for none.
- **Nulls.** A column of type `null`, which holds nothing but nulls, makes no column of its own.
  Its values land as nulls in a column of the same name that a value of another type made.

### Widening a column

A column widens in place only where every value it holds keeps its value: by `ALTER TABLE …
ALTER COLUMN … TYPE`, in the transaction of the schema change.

| From | To |
|---|---|
| `smallint` | `integer`, `bigint` |
| `integer` | `bigint` |
| `real` | `double precision` |
| `numeric(p,s)` | `numeric(p2,s2)`, where `s2 >= s` and `p2 - s2 >= p - s` |

A column already wider than a batch's values is left as it is: a `bigint` column takes `int32`
values, and a `numeric(12,4)` one takes `decimal(10, 2)` values. A column is never narrowed or
rounded. Any other change of a column's type goes as the stream's schema policy says.

- **A widen rewrites the table.** Every widen but one that only grows a `numeric`'s precision
  rewrites the table and its indexes, under an exclusive lock that blocks its readers too, and
  holds the schema's lock while it runs: other pipelines of the schema cannot open sessions or
  table writers meanwhile, and fail at `timeouts.lock`. A widen of a large table needs
  `timeouts.statement`, and the engine's `connector_wait`, raised past how long it takes. Give a
  pipeline with large tables a schema of its own ([locks](destination.md#locks)).
- **A column a view reads does not widen.** Postgres does not change the type of a column a
  view or a rule reads, or a trigger's or a policy's definition names: the destination answers
  the widen as a `Data` error coded `schema_conflict`, and the engine keeps the column as it is
  and routes the values it cannot hold to a variant column ([readers](destination.md#readers)).

## Refused values

A flush stages all of its batch or none of it. Before a byte of a batch is sent, the destination
refuses every value its column cannot hold as the value itself:

| A value | Refused as |
|---|---|
| Text holding a NUL, or JSON escaping one as `\u0000` | `Data`, `text_unstorable` |
| A date before 4714-11-24 BC or after 5874897-12-31, or a timestamp before 4714-11-24 BC | `Data`, `value_out_of_range` |
| A timestamp in seconds or milliseconds after 294247-01-10 04:00:54.775807, past the microseconds a 64-bit integer counts | `Data`, `value_out_of_range` |
| A time of day before `00:00:00` or past `24:00:00` | `Data`, `value_out_of_range` |
| A decimal of more digits than its column holds | `Data`, `value_out_of_range` |
| A JSON number past the range of `numeric`, in a `jsonb` column | `Data`, `value_out_of_range` |
| A row of more than 1,000,000,000 bytes of text and bytes | `Data`, `value_out_of_range` |
| A time or a timestamp finer than a microsecond | `Data`, `value_unrepresentable` |
| A column of an Arrow type its table's column does not hold | `Data`, `type_unstorable` |

- Each refusal names the table, its column and the row's place in its batch, never the value,
  which may be a secret. A `Data` error ends the run, which the engine does not retry: the same
  batch fails the same way.
- Postgres would read a date or a timestamp past its calendar as `infinity` or `-infinity`, or
  refuse it, so the destination refuses it first.
- `json` columns store what `jsonb` refuses: a NUL escaped as `\u0000` in a JSON string, and a
  number past `numeric`'s range.
- A value the destination cannot judge before sending it is refused by Postgres inside the
  flush's transaction, which then stages nothing, as a `Data` error coded `value_refused`. One
  that Postgres refuses as a data exception, class `22`, is told by its `SQLSTATE` and the name of
  its condition alone, since Postgres's text may quote it. A `jsonb` document past Postgres's own
  limits, or a merge key past the size of an index's entry, is refused as
  `program_limit_exceeded`, `54000`, whose text names the limit, not the value, and is kept.
