# Types

How each logical type of the engine lands in a Postgres table, and the values the destination
refuses; then how a column of each Postgres type is read, what it lands as, and the values a
read refuses. Types reach a destination, and leave a source, as the engine's logical types,
named here as the engine's documents and errors name them. A column type is named as Postgres's
`format_type` prints it, which is how `\d` shows it.

Two tests fail where this page differs from the code. `the_type_table_in_the_guide_is_the_code_s`
renders the type table from the connector's type table, `types.rs`, and checks the table of
refused values against the text it keeps of each refusal, with the code the connector refuses it
with. `the_read_table_in_the_guide_is_the_code_s` renders the [read direction](#reading-a-table)
from how the connector reads each type, `types/read.rs`, and checks the table of values a read
refuses the same way.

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
refuses every value its column cannot hold as the value itself, coded with the SDK's codes of
refused values, `nurt_connector`'s, which every connector refuses alike with and a host keeps
whole:

| A value | Refused as |
|---|---|
| Text holding a NUL, or JSON escaping one as `\u0000` | `Data`, `text_unstorable` |
| A date before 4714-11-24 BC or after 5874897-12-31, or a timestamp before 4714-11-24 BC | `Data`, `value_out_of_range` |
| A timestamp in seconds or milliseconds after 294247-01-10 04:00:54.775807, past the microseconds a 64-bit integer counts | `Data`, `value_out_of_range` |
| A time of day before `00:00:00` or past `24:00:00` | `Data`, `value_out_of_range` |
| A decimal of more digits than its column holds | `Data`, `value_out_of_range` |
| A JSON number past the range of `numeric`, in a `jsonb` column | `Data`, `value_out_of_range` |
| A row of more than 1,000,000,000 bytes of text and bytes | `Data`, `limit_exceeded` |
| A time or a timestamp finer than a microsecond | `Data`, `value_unrepresentable` |
| A column of an Arrow type its table's column does not hold | `Data`, `type_unstorable` |

- Each refusal names the table, its column and the row's place in its batch, never the value,
  which may be a secret: `table "orders": column "note", row 3: …`, each name quoted as the SDK
  quotes one, `nurt_connector::in_quotes`, so a quote, a run of spaces or a character that
  hides or reorders text within it is written as an escape. A `Data` error ends the run, which
  the engine does not retry: the same batch fails the same way.
- A row past its bytes is refused with the limit, which the error carries, as the row's bytes
  of text and bytes as far as the value that takes it past. That value is refused so whatever
  else would refuse it, as one holding a NUL: of the SDK's codes, a size beyond a limit comes
  first.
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

## Reading a table

A column is read by binary `COPY` of an expression of it, and lands as a logical type. A type
whose every value a logical type holds is read as itself, in its binary form, and so is one whose
ordinary values fit and which holds a few special values that do not: a read refuses a special
value where it meets one, and the column's text is the way out. Every other type lands as its
exact text, as its type's output function writes it, and an array or a composite as JSON. A
column [the source's configuration](source.md#configuration) lists in `as_text` lands as its exact
text whatever its type, special values included; text of any kind is still read in its binary
form, which is its text.

| Postgres type | Lands as | Read by | Refused |
|---|---|---|---|
| `boolean` | `bool` | Its binary form | None |
| `smallint` | `int16` | Its binary form | None |
| `integer` | `int32` | Its binary form | None |
| `bigint` | `int64` | Its binary form | None |
| `real` | `float32` | Its binary form | None |
| `double precision` | `float64` | Its binary form | None |
| `oid` | `int64` | `::bigint` | None |
| `numeric(10,2)` | `decimal(10, 2)` | Its binary form | `NaN` |
| `numeric` | `utf8` | Its output function | None |
| `numeric(80,2)` | `utf8` | Its output function | None |
| `money` | `utf8` | `::numeric::text` | None |
| `text` | `utf8` | Its binary form | None |
| `character varying(10)` | `utf8` | Its binary form | None |
| `character(5)` | `utf8` | Its binary form | None |
| `name` | `utf8` | Its binary form | None |
| `"char"` | `utf8` | Its output function | None |
| `bytea` | `binary` | Its binary form | None |
| `uuid` | `uuid` | Its binary form | None |
| `json` | `json` | Its binary form | None |
| `jsonb` | `json` | Its binary form | None |
| `date` | `date` | Its binary form | `infinity`, `-infinity` |
| `time without time zone` | `time(Microsecond)` | Its binary form | None |
| `time(3) without time zone` | `time(Microsecond)` | Its binary form | None |
| `timestamp without time zone` | `timestamp(Microsecond)` | Its binary form | `infinity`, `-infinity`, and an instant after 294247-01-10 04:00:54.775807 |
| `timestamp with time zone` | `timestamp(Microsecond, UTC)` | Its binary form | `infinity`, `-infinity`, and an instant after 294247-01-10 04:00:54.775807 |
| `time with time zone` | `utf8` | Its output function | None |
| `interval` | `utf8` | Its output function | None |
| `bit(3)` | `utf8` | Its output function | None |
| `bit varying` | `utf8` | Its output function | None |
| `inet` | `utf8` | Its output function | None |
| `cidr` | `utf8` | Its output function | None |
| `macaddr` | `utf8` | Its output function | None |
| `macaddr8` | `utf8` | Its output function | None |
| `point` | `utf8` | Its output function | None |
| `line` | `utf8` | Its output function | None |
| `lseg` | `utf8` | Its output function | None |
| `box` | `utf8` | Its output function | None |
| `path` | `utf8` | Its output function | None |
| `polygon` | `utf8` | Its output function | None |
| `circle` | `utf8` | Its output function | None |
| `tsvector` | `utf8` | Its output function | None |
| `tsquery` | `utf8` | Its output function | None |
| `xml` | `utf8` | Its output function | None |
| `pg_lsn` | `utf8` | Its output function | None |
| `regclass` | `utf8` | Its output function | None |
| `xid8` | `utf8` | Its output function | None |
| An enum | `utf8` | Its output function | None |
| A range, as `int4range` | `utf8` | Its output function | None |
| A multirange, as `int4multirange` | `utf8` | Its output function | None |
| A type of an extension, as `hstore`, `ltree`, `citext` or PostGIS's `geometry` | `utf8` | Its output function | None |
| Any other type | `utf8` | Its output function | None |
| An array of any type and dimension, as `integer[]` | `json` | `to_json` | An array whose lower bound is not 1 |
| `int2vector` | `utf8` | Its output function | None |
| `oidvector` | `utf8` | Its output function | None |
| A composite type | `json` | `to_json` | None |
| An array or a composite holding an array, as an array of composites that hold one | `json` | `to_json` | An array in it whose lower bound is not 1, or text written as one |
| An array or a composite holding a type cast to JSON by a function, as `hstore[]` | `utf8` | Its output function | None |
| An array or a composite holding an `int2vector` or an `oidvector` | `utf8` | Its output function | None |
| Text of any kind `as_text` lists, as `character(5)` | `utf8` | Its binary form | None |
| Any other column `as_text` lists | `utf8` | Its output function | None |

- **Exact text.** A value's text is what its type's output function writes, as `format('%s', …)`
  calls it, a null kept a null: never a cast to `text`, which a user may have made with a function
  of their own. Every session the connector opens sets `TimeZone` to `UTC`, `DateStyle` to `ISO`,
  `IntervalStyle` to `iso_8601`, `extra_float_digits` to 3 and `bytea_output` to `hex`, so a
  value's text, and its text inside JSON, is the same in every database and holds the value whole:
  a float's shortest text that reads back as it, an interval as `P1DT2H3.5S`, a
  `time with time zone` with its offset, as `04:05:06.789+02`, an `inet` as `10.1.2.3`. The
  exception is a `money`, whose text and number follow the server's `lc_monetary`, which the
  connector leaves as the server sets it (below).
- **Text of every kind** is read as itself, in its binary form, which is its text: a `character`
  keeps its padding, so `'ab'` in a `character(5)` lands as `ab   `. `"char"`, whose binary form
  is a byte, is read by its output function.
- **Numerics.** A `numeric` of a precision up to 76 digits and a scale from 0 to its precision
  lands as the decimal of that precision and scale, which holds its every value but `NaN`; it
  holds no infinity. A `numeric` of no precision, of more than 76 digits, of a negative scale or
  of a scale past its precision lands as its text, `NaN` and the infinities included.
- **Money** lands as the text of its number, as `1234.56`. Postgres keeps a `money` as a count
  of its currency's least unit, and reads its number, and its text, by the server's
  `lc_monetary`: the number has as many decimal places as that locale's currency has, two in
  `en_US.UTF-8` and in `C`, none in `ja_JP.UTF-8`, so a value that is `$7.00` under the one lands
  as `700` under the other. `as_text` reads it as its own text, as `$7.00` or `￥700`, which its
  input function reads back under the same `lc_monetary`. The source reads a table keyed by
  `money` whole, by no ordering, and refuses a `money` cursor, `cursor_unordered`: a key's text,
  which a range's bounds and a resumed key would carry in a stream's state, follows
  `lc_monetary`, and under another locale of the same symbol reads back as another amount, as
  `$1.50` written under `en_US` reads as `$ 150,00` under `es_AR`. Inside an array or a
  composite, a `money` lands as its text.
- **`oid`** is unsigned, so it lands as an `int64`, which holds every one.
- **Times and timestamps** of any precision land in microseconds, which is what Postgres keeps of
  them. A timestamp with a time zone is an instant, in `UTC`. A time of `24:00:00` lands as the
  end of its day, 86,400,000,000 microseconds, as Postgres holds it; some readers of Arrow refuse
  a time of day that is not under 24 hours.
- **Arrays** of any type and of any dimension land as the JSON `to_json` writes, nulls included:
  `{{1,2},{NULL,4}}` as `[[1,2],[null,4]]`. A type is an array where the catalog says so, by its
  element type and its subscripting, never by its name. A JSON array counts from its first
  element, so an array whose lower bound is not 1 in some dimension, as `[0:1]={1,2}`, is refused
  rather than shifted. The catalog's `int2vector` and `oidvector` are arrays that count from 0,
  so a column of either lands as its text, as `1 2`, and so does an array or a composite that
  holds one, as `{"1 2"}`: their text shows no bounds, so they could not be found inside JSON.
- **Composites** land as the JSON object of their fields, as `{"a":1,"b":"x"}`.
- **Arrays below the top of a value**, in a composite's attribute, as an array's element, or as
  the base of a domain that is either, are refused where one counts from another bound, however
  deep: the read finds the decoration of an array's bounds, as `[0:1]=`, in the value's text,
  where it is never escaped. Every array whose text Postgres writes as an array's shows that
  decoration; the vectors, whose text is their own, make their value land as its text instead. Text inside the value written as such a decoration is refused as
  well, since it cannot be told apart: it is refused, never changed. A column that holds no array
  below its top is not looked into.
- **A type cast to JSON by a function**, as an extension's `hstore` is, would land as what the
  function makes of it, since `to_json` calls a type's cast to JSON in place of its text. An
  array or a composite that holds one anywhere lands as its text instead, as `hstore[]` does.
- **Domains** are read as the type they are a domain of, its precision included: a domain over
  `numeric(10,2)` lands as `decimal(10, 2)`.
- **Other types**, extensions' among them, are told by their kind in the catalog, then by their
  name, so a type of another schema that bears the name of one of Postgres's own is read as its
  text, never as the type it shares a name with.

### Values a read refuses

A value a column's type holds and its logical type does not is refused as the read meets it,
before its batch is pushed, coded with `nurt_connector`'s codes as a write's refusals are:

| A value read | Refused as |
|---|---|
| `infinity` or `-infinity`, of a `date` or a timestamp | `Data`, `value_unrepresentable` |
| A timestamp after 294247-01-10 04:00:54.775807, past the microseconds since 1970 a 64-bit integer counts | `Data`, `value_unrepresentable` |
| `NaN`, of a `numeric` of a precision | `Data`, `value_unrepresentable` |
| An array whose lower bound is not 1, in any dimension | `Data`, `value_unrepresentable` |
| A value holding such an array below its top, in a composite's attribute or as an array's element, or holding text written as one | `Data`, `value_unrepresentable` |
| A row whose values take more bytes than a row may | `Data`, `limit_exceeded` |

- Each refusal names the column and the row by its key, never the value: `column "v" of the row
  keyed ("7")`, each of the key's values as its text, quoted as the SDK quotes a value, and cut
  within its quotes past 128 bytes, where it ends in `…"`. A row of a table with no primary key
  is named as a row.
- A special value is never read as a null, or as the largest value its logical type holds. The
  way out, which the refusal's hint gives, is `as_text`: a column it lists lands as its exact
  text, `infinity`, `NaN` and `[0:1]={1,2}` included.
- A batch ends before a row that would take its values past half the frame the engine reads in:
  a value of text or bytes takes its bytes and four more, any other value the bytes of its slot.
  A row may take the frame less what the frame keeps beside its values, counted without the text
  of its key and its cursor, which the read never pushes
  ([the source](source.md#reading-a-table)); a larger one, as one value larger than the frame, is
  refused at the length that takes it past, before its bytes are read; it is never cut. The
  refusal names the column of the largest value so far, and carries the limit, the bytes a row
  may take, and the row's bytes as far as that length.
