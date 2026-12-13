# ADR 0010: Key ranges carry their bounds

Status: accepted, 2026-12-08.

## Context

The Postgres source reads a table with a primary key, and no cursor column, in partitions the
engine reads in parallel, each a range of the key's leading column. Four facts of the engine, at
the commit this repository pins, shape how:

- the engine plans a stream read in full once an attempt, before any of its partitions reads,
  from the stream's committed state. That state is empty exactly where no position of the stream's
  full read has landed, as at a new full read, which always starts from empty state;
- state records only partitions that sealed a position: a checkpoint, or the end of a read that
  pushed rows. A resumed full read's state may name some of its plan's partitions and not
  others;
- a bounded partition whose read ends on pushed rows is done; one whose read ends at a checkpoint
  is left at that cursor, and a full read completes once every partition's read has ended,
  whatever position each was left at;
- an id holds at most 256 bytes of printable text, a cursor at most what whoever takes the read
  takes, 4 KiB at the least, and the partitions an attempt's streams read at once at most
  `MAX_PLAN_PARTITIONS`, 16,384.

And four of Postgres's:

- `pg_stats` keeps a histogram of each column `ANALYZE` read, whose bounds part its values into
  buckets of about as many rows each; it moves each time a table is analysed, by autovacuum or by
  hand. Autovacuum analyses each partition of a partitioned table, and never the partitioned table
  itself, whose own histogram, of all its rows, only an `ANALYZE` of it keeps;
- `COPY` takes no parameters: `COPY (SELECT … WHERE k > $1)` is refused as it is bound;
- a statement can read a value of any type from its text only by naming the type, or through a
  type the statement already names. The table's own row type is one: `json_populate_record`
  reads each field of a JSON object through its column's input function;
- a bare operator is found through the session's `search_path`, which the source's sessions set
  to `pg_catalog` alone, while an `ORDER BY` and an index order by the type's own default btree
  ordering: a `citext` key's `k > v` there is `text`'s `>`, through `citext`'s cast to `text`,
  which tells `A` from `a`, while its order and its index hold them equal.

## Decision

**A partition's rows are a function of its id alone.** A range's id carries its bounds,
`r:<tag>:<low>:<high>`: each the leading column's text, its type's output, which its input reads
back, with each byte that is not printable ASCII, and `%` and `:`, written `%` and two upper-case
hex digits; an open end is empty. An id is parsed back only where writing its range, under the
table's tag, gives the id again, so a range has one id. A bound that is empty text is none an id
holds, since its id could not tell it from an open end.

**Each id of a part bounded or positioned under an ordering carries the tag of that ordering.** A
bound's text, and a position's, mean something only under the ordering they were written under:
the column's type as its domains resolve it, its typmod and its collation, the collation by what
it is, never by its name. So every id that one holds names the ordering after its kind: a range,
`r:<tag>:<low>:<high>`; the whole of a table read by its key, `whole:<tag>`; and the partition of a
table read by its cursor column, `cursor:<tag>:<column>` (ADR 0011). A table read whole by no
ordering keeps `whole`.

- The ordering is the columns the part is bounded or positioned by, in order: the key's, or the
  cursor column. The tag is FNV-1a 64, its offset basis `0xcbf29ce484222325` and its prime
  `0x100000001b3`, of ten fields for each column in order, each a raw value of the catalog as
  text, followed by one zero byte, which none of them holds:
  1. the column's name, `attname`;
  2. its type's schema, `nspname`, its domains resolved;
  3. its type's name, `typname`, its domains resolved (`int8`, `varchar`, `citext`);
  4. the typmod its innermost domain gives it, in decimal, `-1` for none;
  5. its collation's provider, `collprovider`: `c` for libc, `i` for ICU, `b` for the builtin
     provider;
  6. whether the collation is deterministic, `true` or `false`;
  7. its `collcollate` and
  8. its `collctype`, a libc collation's locale, filled for libc's provider, `c`, alone: an ICU
     or builtin collation orders by its own locale, whatever libc locale a database gives it
     beside that, and `pg_collation` holds neither for a named one;
  9. its locale, an ICU or builtin collation's;
  10. its ICU rules.

  Fields 5 to 10 are what `pg_collation` says the collation is, never its name, so two names of one
  collation give one tag and a renamed collation keeps it. The database's default collation,
  `default`, is read from `pg_database` for the current database: `datlocprovider`, `true`,
  `datcollate` and `datctype` where the provider is libc's, its locale and its rules. So a column of
  the default collation carries one tag in two databases whose default is defined by the same
  fields, and two where a field differs; an ICU or builtin database's default carries the tag of the
  named collation of its locale, as an ICU `en` database's does `en-x-icu`'s, whatever its libc
  locale. Fields that differ where the order does not are refused too, which is loud and safe: a
  libc locale spelled otherwise, as `en_US.utf8` and `en_US.UTF-8`, and a collation of code-point
  order named otherwise, as libc's `C` and `POSIX`, `ucs_basic` and the builtin `pg_c_utf8`. Folding
  them would add rules to the tag. A type of no collation leaves all six empty. The locale is
  `colllocale` and `datlocale` on 17 and later, `colliculocale` and `daticulocale` on 15 and 16; the
  rules are `collicurules` and `daticurules` on 16 and later, and none on 15. The query reads each
  by its name from `to_jsonb` of the row, so one statement serves every major, and a field a major
  lacks, or holds null, is empty, but the provider of a collation a column has: where that reads
  null, as Postgres 14's catalog holds none of a database's default, the source refuses the column
  as it reads the catalog, `Internal`, naming the column, its table and the server's major, and
  never digests it as a column of no collation. No field is text the server renders, as
  `format_type` and `quote_ident` render it, following the session's `quote_all_identifiers`, which
  a role or a database may set.

  It is written as 16 lower-case hex digits. A key of one column `k` of `integer` is
  `k\0pg_catalog\0int4\0-1\0\0\0\0\0\0\0`, whose tag is `0b951a851022f304`, and one of `c` of
  `text COLLATE "C"` is `c\0pg_catalog\0text\0-1\0c\0true\0C\0C\0\0\0`, whose tag is
  `a7c8a4007f40b1b1`, and one of `k` of `text COLLATE "en-x-icu"` is
  `k\0pg_catalog\0text\0-1\0i\0true\0\0\0en\0\0`, whose tag is `8b3683b6d1ff4b58`. Ids persist
  between runs and releases, so a unit test holds these and FNV-1a 64's own vectors, and a test
  on every major reads from the catalog the tags of a key `k integer`, `0b951a851022f304`;
  `k text COLLATE "C"` and the default of a libc `C` database, `13fefc91a14f0b09`; and
  `k text COLLATE "en-x-icu"` and the default of an ICU `en` database over `LOCALE 'C'`,
  `8b3683b6d1ff4b58`.
- A state written under another ordering, a column of it renamed, retyped or given another
  collation since, or a key of other columns, names partitions no plan of the table names, so the
  plan refuses it, `partition_invalid`, before any read, as any foreign state. Where the id is of
  the kind the table's partitions take but carries another tag, and, of a cursor, names the
  table's cursor column, the refusal says the state was written under another ordering of the
  columns, names them with their types and collations as they stand now, and says to reset the
  stream; the tag is a digest, so what they were is not known. It names no value. The partition
  of another cursor column is refused naming the partition the table is read in (ADR 0011).
- A retype that keeps the order, as `integer` to `bigint` or `varchar(10)` to `varchar(20)`, is
  refused too: it changes the tag. Reset the stream after it, so a new full read plans the table
  from empty state.
- An id holds 256 bytes, the SDK's `limits::MAX_PARTITION_ID_BYTES`. A range's kind, its tag and
  its three `:` take 20, so each bound takes at most 118 bytes escaped, and any two make an id. A
  cursor's id of a 63-byte name, all escaped, takes `cursor:`, the tag, a `:` and 189 bytes, 213
  in all. An id past 256 bytes, as of a name a server built with a longer `NAMEDATALEN` allows, is
  refused as the source connects, as the SDK refuses a partition no id takes, `Config` coded
  `partition_id_invalid`, naming the table and the column, the id's refusal its cause and, in
  process, the SDK's limit its limit: over the wire, whose protocol names no limit of a
  partition id's bytes, the refusal comes without one.

Within one connected source, `holds` refuses a column whose type or collation changed as
`stream_changed`, under each read's lock, as `check` does, the collation compared by the same
fields the tag digests, so the tag's ordering is the one a read reads under.

**The source's sessions pin what renders text.** Each sets, as it connects and whatever a role or
the database sets, `quote_all_identifiers` off, `search_path` to `pg_catalog`, `TimeZone` to UTC,
`DateStyle` to ISO, `IntervalStyle` to `iso_8601`, `extra_float_digits` to 3, `bytea_output` to hex,
`standard_conforming_strings` on and `client_encoding` to UTF8. A bound's text and a cursor's value
are a type's output, which the next read's input must read back as the same value under the
ordering: `TimeZone`, `DateStyle`, `IntervalStyle`, `extra_float_digits` and `bytea_output` change
that output. `lc_monetary` changes a `money`'s, and the source leaves it as the server sets it, on
purpose, so a value's text is as the server prints it: so it orders no key or cursor by `money`
(below), whose text would read back as another amount under another locale of the same symbol, as
the [types guide](../types.md#reading-a-table) says. A bare operator is found
through `search_path`, and a literal's backslashes read through `standard_conforming_strings`. The
names the catalog renders, as `format_type` renders a type for the type mapping, follow
`quote_all_identifiers`, which is set first, since the server renders a setting's value as it is
set, the search path's among them.

**Statistics decide a plan from empty state, and never one from state.**

- A plan from empty state splits the table afresh: one range for each `RANGE_BYTES`, 32 MiB, of
  the table's `pg_table_size`, its leaf partitions' summed for a partitioned table, at most
  `MAX_RANGES`, 32. The split points are bounds of the leading column's histogram at equal
  shares of its buckets, never its first or last, ranked in Postgres by the column's own type,
  each run of bounds equal by it one bound that carries the run's buckets. A table never
  analysed, one of less than two ranges' bytes, one whose histogram parts nothing, or one whose
  key's type refuses a bound of its histogram, as a domain's constraint added `NOT VALID` refuses
  a value `ANALYZE` read before, is one partition, `whole:<tag>`.
- A partitioned table with no histogram of its own is split by its leaf partitions' histograms,
  their bounds ranked together. Each bucket weighs its leaf's bytes, shared among the leaf's
  buckets, and the points are the bounds where the weight below them reaches each of as many
  equal shares of the whole as there are ranges. A leaf with no histogram weighs nothing: points
  only balance the ranges, and the ranges cover the key whatever their points.
- A plan from state names the ranges its ids carry, and covers each stretch of the key they leave
  out with one range of its own: before the first, between two that do not meet, after the last.
  Postgres ranks every bound, by the column's own type, so two ranges meet where the bound of one
  equals the other's by the type, whatever their texts. The gaps of a resumed plan are the
  stretches of ranges no position landed for, whose rows nothing committed. Statistics that moved
  since change nothing: the same state plans the same ranges.
- A state that names a partition no plan of the table names, its whole beside ranges, ranges that
  overlap, or a gap whose bounds no id holds, is refused, `partition_invalid`, before any read:
  reading around it could land rows twice.

**A split point too long for an id is left out.** Each bound a split takes is at most half an id's
room beside its tag, 118 bytes escaped, so that any two make an id, and so does every gap between
them. A point
past that is left out, and its neighbours take its rows; a table whose points are all left out is
one partition, `whole:<tag>`.

**A table read by its key is read in its key's order and checkpointed.** Each partition,
`whole:<tag>` or a range, reads its rows ordered by the key, and checkpoints at the key of the last
row of each batch as it pushes the next, so its last batch goes with no checkpoint after it, and
the engine records it done. A read of no row sends nothing. A key whose cursor passes the limit of
whoever takes the read has its checkpoint passed over, never cut: the next, or the read's end,
stands for it. A read resumed past a key reads the rows past it in the key's order, within its
range; a key of another count of columns, one its columns' types do not read, or one outside the
range, is `cursor_invalid` before any row.

**Bounds reach a `COPY` as a setting.** In the read's transaction, after it lifts its timeouts,
`SELECT pg_catalog.set_config('nurt.bounds', $1, true)` binds one JSON object of the bounds' texts.
The `COPY` reads it once, in a materialized common table expression that populates the table's
row type from each bound's object.

**Bounds are compared by the operators of the key's own ordering.** Discovery reads, for each
column of the key, the default btree operator class of its type, as Postgres takes it for an
`ORDER BY` and an index, and of its family the operators of strategies 1 (`<`), 3 (`=`), 4 (`>=`)
and 5 (`>`), each one's schema and name from `pg_operator`; ADR 0011 says how. A read names each
`OPERATOR("x".>)`, the schema quoted, so a `citext` key is compared by `citext`'s operators, in the
order its index and its `ORDER BY` hold. Within a range it reads `(k1) OPERATOR("x".>=) (SELECT …)
AND (k1) OPERATOR("x".<) (SELECT …)`. Past a key whose columns' `>` are one operator name of one
schema, it reads a row comparison, `(k1, k2) OPERATOR("x".>) (SELECT …)`; past one whose columns'
are not, as an `integer` and a `citext` are, which one row comparison cannot name, it reads the
key column by column, `k1 OPERATOR(a.>=) v1 AND (k1 OPERATOR(a.>) v1 OR (k1 OPERATOR(a.=) v1 AND
(k2 OPERATOR(b.>) v2)))`, each `v` a `(SELECT …)` of the bound. Probed with `EXPLAIN` on 15 and 19,
the planner takes the range's bounds, a row comparison and the leading `>=` of a key read column
by column as index conditions, and filters the rest, which only the rows of the leading column's
bound reach; reading such a key whole would read it unsplit. A key a column of which takes no
class whose operators a statement can name is read whole, by no ordering, as `whole`, unread in
any order and never checkpointed, and so is a key of a type the source does not order (below).

**What a statement splices, and what it never does.** A read's statements, and a plan's, hold the
catalog's identifiers, each quoted: the schema, the table, the columns and an operator's schema.
They hold an operator's name as the catalog holds it, where no quoting is: one that holds a
character an operator's name may not, or `--` or `/*`, which would start a comment there and which
`CREATE OPERATOR` refuses, or more than 63 bytes, is no operator a read names, and its key is read
whole. They never hold a bound's value, a type's name or text a host chose: values
reach a statement as the setting, or as parameters.

- A record is populated over a null of the row type, `json_populate_record(NULL::s.t, …)`, which
  reads no row of the table, where no column of the table is of a domain. Over a null, each
  column a bound does not name goes through its type's input as a null, and a domain may refuse
  it, as one that holds no nulls does, whatever column of the table it types. So a table with a
  column of a domain, its declared type before it is resolved, is populated over a row of its
  own: its first by its key, `… FROM s.t AS nurt_row ORDER BY nurt_row.k LIMIT 1`, which the key's
  index finds, each column of the key named with the row's alias, which no output of the
  expression can take. Such a table that holds no row reads no bound, and no row.
- A read takes the base from the table's columns as its own check reads them, under the lock it
  holds until it ends, not as the source found them: a column retyped to a domain over its type
  or from one, or a column of a domain added, since the source connected, moves the base of the
  reads after it, and neither `check` nor a read refuses it, since the type a domain resolves to,
  and so the ordering, is the same.
- A plan's bounds, and a resumed key's check, are statements of their own, not a `COPY`: their
  texts are bound as parameters in text, each the text of an array, typed by the column through
  `CASE WHEN false THEN ARRAY[(SELECT k FROM t LIMIT 0)] ELSE $n END`, so each is read by its
  type's input, and a text the type refuses is the server's refusal of a value. An array keeps a
  domain's own type, where Postgres would read a parameter of the column's type alone as the
  type the domain is over, and never check the domain's constraints. Each bound is taken from the
  array by its subscript, since `unnest` in a `FROM` spreads a composite's fields.

**A table keyed by an array is read whole**, as a table with no key is: its key's text would be
bound as an element of an array of the column's type, and an array of arrays is one array of more
dimensions, whose elements are no arrays.

**The source orders a key only by types whose order it knows.** A key is read by ranges, and
checkpointed, only where every type of each of its columns' trees orders by what the tag holds.
The tree is walked through domains' bases, arrays' elements, ranges' subtypes, multiranges' ranges
and composites' attributes: a domain orders as its base, and an array as its element, by the
column's own collation. Every other type of the tree is one of these:

- a collatable type of `pg_catalog` at the top of the tree that the list names, `text`,
  `varchar`, `bpchar` and `name`: the column's `attcollation`, which the tag holds, orders it;
- `citext`, a member of its extension, in whatever schema the extension is in, `pg_catalog`
  among them, at the top of the tree of a column of the database's default collation. It
  lower-cases its strings by the database's default collation, whatever the column's, and orders
  them by the column's: the tag holds both only where they are one, the default;
- a range of `pg_catalog` the source's list of ranges names, `daterange`, `int4range`,
  `int8range`, `numrange`, `tsrange` and `tstzrange`, or a multirange of one, `datemultirange`,
  `int4multirange`, `int8multirange`, `nummultirange`, `tsmultirange` and `tstzmultirange`, which
  its list of multiranges names. Each compares its subtype by that subtype's default btree
  ordering, under no collation, and its subtype, which the tree holds too, is one the list below
  names;
- a type of `pg_catalog` the source's list names, whose order hangs on its values alone: `bit`,
  `bool`, `bytea`, `char`, `cidr`, `date`, `float4`, `float8`, `inet`, `int2`, `int4`, `int8`,
  `interval`, `macaddr`, `macaddr8`, `numeric`, `oid`, `oid8`, `pg_lsn`, `tid`, `time`,
  `timestamp`, `timestamptz`, `timetz`, `tsquery`, `tsvector`, `uuid`, `varbit` and `xid8`.

Any other key is read whole, by no ordering, as `whole`:

- `jsonb`, anywhere in the tree, as a domain over it, or an array, a range or a composite of it.
  Postgres compares its strings by the database's default collation, whatever the column's, which
  is none for `jsonb`: so the tag holds no collation of it, and a state carried to a database
  whose default orders otherwise would keep its ids, and its bounds and resumed keys would cut the
  rows elsewhere.
- A collatable type below a range, a multirange or a composite, as a range over `text` or a
  composite holding a `text`. Postgres orders it by the range's `rngcollation` or the attribute's
  own `attcollation`, never by the column's, which the tag holds.
- `citext` of a column of another collation, as `citext COLLATE "C"`, a domain over `citext` with
  a collation of its own, or a `citext[]` of one. Its lowering follows the database's default,
  which the tag then does not hold: two databases whose defaults fold `É` otherwise order such a
  key otherwise under one tag.
- A composite, an enum, and a range, a multirange or any other type outside `pg_catalog` but
  `citext`, collatable or not, as an extension's or a user's own. Its definition orders it: its
  attributes, its labels' order, its subtype or its code. That can change under its name, by
  `ALTER TYPE … ADD ATTRIBUTE` while a column uses it, by `CREATE OR REPLACE` of a function it
  compares by, or by dropping the type and making it again, and the tag holds its name alone.
- `money`, whose order is its value's, but whose text, which a range's bounds and a resumed key
  carry, follows the server's `lc_monetary`, which the source leaves as the server sets it: under
  another locale of the same symbol and another decimal mark, `$1.50` written under `en_US` reads
  as `$ 150,00` under `es_AR`, in silence.
- A collatable type of `pg_catalog`'s own internals, `pg_node_tree` and the planner's
  statistics, `pg_ndistinct`, `pg_dependencies`, `pg_mcv_list`, `pg_brin_bloom_summary` and
  `pg_brin_minmax_multi_summary`, whose form is the server's own.
- A type of `pg_catalog` the lists do not name, as a range or another type a later major adds,
  until it is named. A test on every major the testkit runs lists every type of a default btree
  ordering, and every collatable type of `pg_catalog`, and fails on one the lists do not classify.
  A range's ordering is `anyrange`'s, so another lists every range of `pg_catalog` from
  `pg_range`, with its multirange, and fails on one the lists do not name, on one they name that
  the server lacks, and on one whose subtype is not one the list names, or is compared by another
  than its default btree ordering, or under a collation.

Reading such a key whole is the safe default: it costs a read in parallel, never a row. A key of an
array is read whole by the rule above, whatever its element: a `text[]` takes the column's own
collation, which the tag holds, so a cursor of it is ordered (ADR 0011), but a key of it is read
whole as any array is. A cursor of a type the source does not order is refused (ADR 0011).

**Each range is read as a whole table is read.** Its read is one `REPEATABLE READ` transaction
that locks the table and refuses it where `check` would, before any row. A plan locks and checks
it too. Its rows are as of its own snapshot, not one the table's ranges share.

## Consequences

- A null base would refuse every bounded read of a table holding a column of a domain that
  refuses nulls, `23502`: so such a table takes a row of its own as its base.
- The round trip of every key type the source orders, over each base a table may take, is a test
  of the statement a read runs, on every major. One draws its types from the source's lists
  themselves, the ranges and multiranges among them, and fails on a listed type it has no sample
  of, so each type's bound is held to read back as itself. Another holds keys of several columns,
  a domain, a partitioned table, a view and a materialized view. A third holds `citext`, which no
  list names, a key of an `integer` and a `citext` and one of a `citext` and a `bigint`, in a
  database whose default collation is `C`, where `text` orders by bytes and so apart from
  `citext`, which a read compared as `text` would break.
- An operator of a key's ordering moved to another schema after the source connected, which no
  lock of the table holds off, refuses each bounded read of the table as `stream_changed`, before
  any row, until the source connects again. The server refuses the read's `COPY`, or its check of
  where a range resumes, 42883; the read rolls its transaction back and reads the key's orderings
  again in a fresh one, and calls it a change only where one stands otherwise, naming the column.
  Otherwise the server's refusal stands as it is: a function a key's domain calls, dropped, is
  the source's failure, not a moved operator. An extension moved with its type is a retype, which
  `holds` refuses first.
- A state carried between connections that was written under another ordering is refused, and
  the stream is reset; so is one written before ids carried their ordering. This closes, for this
  source, a key changed between attempts: its columns are named in the tag.
- `citext`'s comparison is its extension's own code, which the tag does not hold. A version of
  the extension that lower-cases or compares otherwise would order a `citext` key otherwise under
  the same tag, and a state carried across its upgrade would be read in the new order. This is an
  accepted risk, as a provider's version is: reset the stream after an upgrade of the extension
  that changes how it compares.
- A collation's provider may come to order otherwise under the same fields: an upgrade of ICU or
  of the C library, which Postgres warns of as a mismatch of the collation's version, or
  `ALTER COLLATION … REFRESH VERSION` after one; or a move to a server whose C library or ICU
  orders otherwise, as from glibc to musl, or to another version of glibc, which Postgres never
  warns of, since a database restored there records that server's version. The tag digests no
  version, which a refresh moves for a change of no order too, so a state written before such a
  change is read after it under the new order, and a bound or a position may then cut its rows
  elsewhere: rows may be read twice or passed over. This is an accepted risk: reset the stream
  after an upgrade, or a move, that changes how a collation of a key orders, as Postgres's
  warning says to rebuild what uses the collation.
- A column of `ucs_basic` carries one tag where the collation is libc's `C`, as on 15, and
  another where it is the builtin provider's, as on 19: a state carried across an upgrade that
  changes it is refused, and the stream is reset. So is a state of an ICU collation, or of an ICU
  database's default, whose locale Postgres 15 stored in another form than a language tag, as
  `en_US`, carried by a dump into 16 or later, which stores the tag, `en-US`; `pg_upgrade` keeps
  the locale as stored.
- A read of a range, or past a key, of a table with a column of a domain reads one row of the
  table more, by its key's index: each of its values stored out of line is fetched, a column the
  stream excludes among them, and the expression holds a record of it for each bound. A table of
  no such column reads none.
- A split point is a value of the key, taken from the table's statistics, and an id carries it:
  so does everything that names a partition by its id, the stream's state, the engine's events
  and reports, and the logs. A `partition_invalid` refusal quotes no id a state holds but
  `whole`: it names a range's "a range of its key", and any other by its kind. The stream's state
  holds keys of rows too: each partition a read leaves at a checkpoint, `whole:<tag>` or a range,
  split or not, is kept at the key of the last row it pushed past. A table keyed by values that
  are secret shows some of them in both.
- A resumed read never reads a row twice or misses one whose key is unchanged; a row whose key
  changes while the ranges are read may be read in both its ranges, or in neither.
- A database of many large tables plans up to 32 ranges each, so an attempt reads at most 512
  such tables at once before the engine's 16,384 partitions refuse its plan, `plan_invalid`.
- A table that `ANALYZE` never reached, or a partitioned table none of whose leaves it reached,
  is read whole, by one connection, in its key's order, however large it is.
- A table keyed by a type the source does not order, as `jsonb`, an enum, a composite or a type
  of an extension other than `citext`, is read whole, by one connection, in no order and with no
  checkpoint, so a read cut short reads it again from its start.
