# The Postgres destination

`sh.nurt.postgres` loads a pipeline's streams into tables of one schema of a PostgreSQL database.
Each table has a staging table beside it, which the destination's writers fill with binary
`COPY`; each commit is one transaction that publishes what was staged, writes the pipeline's
state and records its receipt, fenced by the pipeline's epoch. A run's rows land once each,
whatever is retried.

It supports Postgres 15 to 19, as the PostgreSQL project builds them, on Linux and macOS. A
managed service works where it behaves as that Postgres does; none is tested.

## Setting up

### The database

The database must store text as UTF-8, as one made with `CREATE DATABASE analytics ENCODING
'UTF8'` does; the destination refuses any other, `server_encoding_unsupported`, since a name of 63
bytes of UTF-8 may not fit Postgres's limit in another encoding. The server must accept TLS: the
destination connects with `verify-full` unless its configuration says otherwise, so the server's
certificate must name the host the configuration dials and chain to a root the destination
trusts.

### The role

The destination needs a role that logs in, connects to the database, and uses and creates in the
schema its tables land in, and nothing more:

```sql
CREATE ROLE nurt_loader LOGIN PASSWORD 'a password of its own';
GRANT CONNECT ON DATABASE analytics TO nurt_loader;
CREATE SCHEMA loads;
GRANT USAGE, CREATE ON SCHEMA loads TO nurt_loader;
```

- **No superuser**, no `REPLICATION`, no ownership of the schema or of anything the destination
  did not create. It owns the tables it creates and changes only those: a table its pipeline did
  not create is never loaded into. A pipeline's open gives a replica identity to each of its
  tables that has the default identity and no primary key ([publications](#publications)), which
  takes the table's owner: a table of the pipeline's whose ownership was moved to another role
  fails that open as `permission_denied`.
- **A catalog another role made**, as where two roles load into one schema, takes `SELECT`,
  `INSERT`, `UPDATE` and `DELETE` on each of its tables ([the catalog](#the-catalog)) for each
  role that does not own it: `check` and an open refuse a role that lacks one as
  `permission_denied`, naming the table and the `GRANT`.
- **`CONNECT`** is every role's by default; the grant matters where it was revoked from `PUBLIC`.
- **The schema `public`** takes the same grants: `GRANT USAGE, CREATE ON SCHEMA public TO
  nurt_loader`. Since Postgres 15 no role but its owner may create in it unless granted.
- **The password** is stored as `SCRAM-SHA-256`, Postgres's default. The destination refuses a
  server that asks for an MD5 digest or the password in the clear unless the configuration's
  `login` allows it by name.

A test of this repository runs the block above on a database whose `PUBLIC` holds no grant, and
checks that `check` refuses the role before the last grant and passes after it.

### What `check` verifies

`check` succeeds exactly where a run can write, but for a table a publication takes, which is
checked as its pipeline opens and as its table writer opens (below), and creates nothing. It
dials the server as a session does, which checks TLS, the login and the database's encoding, then
within one transaction it rolls back:

- the schema exists, or `schema_missing`;
- the role holds `USAGE` and `CREATE` on it, or `permission_denied`, its hint the `GRANT` that is
  missing;
- no table takes a name the destination keeps for its catalog, or `table_name_clash`;
- what of the catalog is missing can be created, and the role may read and write what stands,
  or `permission_denied`, its hint the `GRANT` that is missing;
- no publication publishes deletes from a table of the destination's own whose replica identity
  was taken from it, or the updates of `_nurt_epochs` or `_nurt_tables`, which the destination
  updates, or `publication_needs_identity` ([publications](#publications)).

A pipeline's `open` starts the same way, so `check` and `open` refuse alike. An open also gives a
replica identity to each table of its pipeline that has the default identity and no primary key,
and refuses, as `identity_pending`, a table of the destination's own of its pipeline that it could
not give one to while a publication of its deletes takes it, which `check`, making nothing, leaves
to the open. `check` knows no stream's write mode, so a table that merges into a publication is
checked as its table writer opens ([publications](#publications)).

### Connections

Each connection sets its `search_path` to the configured schema alone, so a bare name reaches
nothing else, its `application_name` to `nurt-postgres-destination`, and the configured
timeouts. It also sets `client_connection_check_interval` to 5 seconds, so a statement whose
destination was killed ends, and frees its locks, rather than running to its end. A server whose
platform cannot make that check, such as one on Windows, refuses the setting, and the connection
goes on without it, saying so in a debug log line. Each connection turns `jit` off: Postgres's
JIT compiles a statement over a wide table into hundreds of functions, which can take a backend
past the memory its server has, and the destination's statements gain little from it. The
server's own setting, which its other clients run with, is left as it is. A destination holds a
connection for each open session, for schema changes and commits, and at most `writers` more,
shared by its sessions' table writers to stage rows. The server's `max_connections` must leave
room for them.

A network that goes silent, dropping what either end sends without closing the connection, ends
the connection at both ends within `timeouts.silence`, two minutes by default, where the
systems' own defaults wait two hours for an idle peer. The connector's socket probes an idle peer
once the connection has been idle half of it, a minute by default, then every eighth of it, 15
seconds, each in whole seconds, and ends the connection at the fourth probe unanswered; on Linux
it also ends one whose data goes unacknowledged for all of it. So a statement the destination
waits on or writes fails as `connection_lost` within `timeouts.silence` of the silence, and the
engine's retry dials again. Each connection sets the server's end alike, `tcp_keepalives_idle`,
`tcp_keepalives_interval`, `tcp_keepalives_count` and `tcp_user_timeout`, 60, 15, 4 and two
minutes by default, so the server ends its backend within it too, and the client check ends a
statement that waits on a lock or computes, rather than sending, at its next check: what the
statement held, its locks and its snapshot, is freed within `timeouts.silence` and five seconds
of the silence. A server whose platform cannot set one of them, as one on Windows cannot set
`tcp_user_timeout`, says so in its own log, naming the socket's option alone, and goes on
without it. A shorter `timeouts.silence` notices a failed network sooner, and ends a connection
a network merely paused for that long; `8s` is the least, at which probes come every second.

A connection keeps prepared, by their text, at most 256 of the statements whose text is the same
from one use to the next, whose plan reads no statistics and whose values are the destination's
own: the reads of the destination's catalog and of the server's, the locks, the `COPY` of a
table's staging, and the writes of the catalog but the state records. Each is prepared at its
first use on the connection and run by name after, which spares a round trip and its parsing
each time; the server may plan one without its values from its sixth run on, under its
`plan_cache_mode`, which plans these statements alike either way. A commit's publish, which the
server plans with the statistics of what the commit staged, its state records, whose keys and
values are the source's, and every change of a schema, are prepared for each use. A pooled
connection keeps its statements while it is idle, and they end with it.

A transaction's statements that do not read one another's answers are sent at once, in one round
trip, and the server runs them in the order sent: a flush's lock, owner record and columns, then
its `COPY`'s end with each segment's record; a commit's durability, locks, fence row and segments,
then every table's owner record and columns, then its publish, the delete of what it published
from staging, its state and its receipt. Every value is
bound before any of them is sent, and where the server refuses one, the statements after it meet
the transaction it aborted: the error told is the first in the order sent, as that statement's
own. Every `COMMIT` is sent alone, once every answer before it is read. Once its
connection keeps its statements, a flush whose batches share their columns takes six round
trips, and at least two more for each further run of batches of other columns, which a `COPY` of
its own stages; a commit that drops, swaps and abandons nothing, and empties no staging
([Commits](#commits)), takes at most six, however many tables it publishes; abandoned segments, a
swap and a drop each read what they change, in round trips of their own. A commit that empties a
staging takes two more, and one more for each further staging it empties: each staging's lock is
taken in a round trip that ends with the read under it, since a refused lock aborts every
statement sent after it, and its emptying is sent with the next. One that falls back from
emptying to deleting takes one more for its rollback.

Connect to the server directly, or through a pooler in session mode. A pooler in transaction
mode, such as PgBouncer's `pool_mode = transaction` or a managed service's pooled endpoint, is not
supported: it runs each transaction on whichever server connection is free, which neither the
session's `search_path` nor its timeouts follow, so a bare name could reach another schema. Nor
do the statements a connection keeps prepared, which outlive a transaction: one kept on a server
connection could be run on another, where it is missing, or where another client's statement
holds its name. PgBouncer's `max_prepared_statements` follows prepared statements across server
connections, but not the rest of the session. Each connection checks that its bare names reach
the configured schema once its settings are made, and is refused as `search_path_overridden`
where they reach another, its hint to connect directly or through a pooler in session mode; a
cheap guard, which a pooler that happens to keep a session on one server connection passes.

## Configuration

A pipeline document gives the configuration as the destination's `config`. Secrets are
references the host resolves, never the secret itself:

```yaml
destination:
  connector: sh.nurt.postgres
  config:
    host: db.example.internal
    database: analytics
    user: nurt_loader
    password: "${secret:pg_password}"
    schema: loads
```

### The connection

| Field | Default | What it is |
|---|---|---|
| `host` | | The server's host name or address |
| `port` | `5432` | The server's port |
| `database` | the user's name | The database to connect to |
| `user` | | The role to log in as |
| `password` | | The role's password; a secret |
| `dsn` | | The connection as one URL, in place of the five fields above, `postgres://` or `postgresql://`, whose only parameter may be `sslmode`, no weaker than `tls.mode`; a secret as a whole |
| `tls.mode` | `verify-full` | `verify-full` checks the server's certificate against the trusted roots and its host name; `verify-ca` against `tls.ca` alone, which it needs, since any of the system's roots signs a certificate for a name its holder controls; `require` encrypts and trusts any certificate; `disable` sends everything, the password included, in the clear |
| `tls.ca` | the system's roots, under `verify-full` | PEM text of the CA certificates to trust, such as `"${file:/etc/nurt/pg-ca.pem}"` |
| `tls.client_cert` | | PEM text of a client certificate chain to present where the server asks for one, as it does with an `ssl_ca_file`: a role whose `pg_hba.conf` line is `cert` logs in by it, with no password |
| `tls.client_key` | | PEM text of the client certificate's key; a secret |
| `login.channel_binding` | `prefer` | Whether the login binds to the TLS channel: `prefer` binds where the server offers it, `require` refuses a server that does not, `disable` never binds |
| `login.allow_md5` | `false` | Accept a server that asks for an MD5 login |
| `login.allow_cleartext` | `false` | Accept a server that asks for the password in the clear |
| `timeouts.connect` | `10s` | Reaching the server and logging in |
| `timeouts.statement` | `30m` | Running one statement |
| `timeouts.lock` | `30s` | Waiting for one lock |
| `timeouts.idle_in_transaction` | `5m` | Holding a transaction open without a statement |
| `timeouts.silence` | `2m` | Bearing a network gone silent, which answers neither end, before either ends the connection ([connections](#connections)): from `8s` to `8h` |
| `allow_plaintext` | `false` | Allow `tls.mode` `disable` |

The connection is either the five fields or `dsn`. TLS material is PEM text, never a path: a
`${file:…}` reference has the host read the file. The configuration's check reads it as the TLS
client does. Text outside its blocks, such as the `# label` line a system's CA bundle has before
each certificate, is skipped, and so is a block of a label the TLS client does not read, such as
the `EC PARAMETERS` that `openssl ecparam` writes before a key. Every other block is whole, its
`BEGIN` and `END` lines each at the start of its line, and of its field's kind: certificates in
`tls.ca` and `tls.client_cert`, and in `tls.client_key` an unencrypted key, of PKCS #8, PKCS #1 or
SEC1. A timeout is written as a document writes a duration: `"250ms"`, `"30s"`, `"5m"`.

A login binds to the TLS it runs over where `login.channel_binding` lets it and the server offers
it, as one over TLS does, which keeps a man in the middle out. A proxy that ends the connector's
TLS and passes the login through to the server over TLS of its own shows the connector its own
certificate: the login is bound to that one, and the server refuses it, `login_failed`, whether
binding is preferred or required. A proxy placed so on purpose, one that passes the login through
rather than logging in to the server itself, needs `login.channel_binding` `disable`, and the
connection is then as safe as the proxy and its path to the server.

### The destination

| Field | Default | What it is |
|---|---|---|
| `schema` | `public` | The schema every table lands in, and the destination's own tables beside them |
| `writers` | `8` | The most table writers staging at once, each on a connection of its own |
| `json` | `jsonb` | The column type JSON lands in, `jsonb` or `json` ([types](types.md)) |

### Refused configurations

A configuration is refused when the destination is configured, before any connection, as a
`Config` error whose message names the field and never quotes its value; where a setting mends
it, its hint says which:

| Code | Where |
|---|---|
| `connection_missing` | Neither `dsn` nor `host` is given; or neither names a user, which is refused at the first connection, before it is made |
| `connection_ambiguous` | Both `dsn` and a field of the connection, its hint to give one; a `dsn` whose `sslmode` is weaker than `tls.mode`, its hint to drop the `sslmode`; `tls.ca` with `tls.mode` `require`, which uses no root, its hint to use `verify-ca` or `verify-full`; TLS material, or `login.channel_binding` `require`, with `tls.mode` `disable` |
| `dsn_invalid` | A `dsn` that is not such a URL, or holds a parameter other than one `sslmode` |
| `plaintext_refused` | `tls.mode` `disable` without `allow_plaintext`, its hint to set it |
| `tls_ca_missing` | `tls.mode` `verify-ca` without `tls.ca`, its hint to set it or use `verify-full` |
| `client_identity_incomplete` | `tls.client_cert` without `tls.client_key`, or the reverse |
| `tls_material_invalid` | TLS material that is not PEM of the kind its field holds |
| `schema_reserved` | A `schema` that starts with `pg_`, or is `information_schema` |

An unknown field is refused too, as the engine refuses it.

## What it keeps in the database

Every table the destination creates is in the configured schema, and every name it gives one of
its own starts with `_nurt_`, a prefix no pipeline's table may take. A name it derives that
would pass Postgres's 63 bytes is written as `_nurt_fit_` and a hash of the whole.

A stream's table is named as the engine names it, after the stream, and the destination's
identifiers take any character. A stream of a namespace, as each of the Postgres source's is,
lands in a table named by its namespace and its name joined by `__`: the stream `sales.orders`
lands as `sales__orders` in the configured schema, queried unquoted, as
`SELECT * FROM loads.sales__orders`. A `__` within the namespace or the name is written `_x5f_`,
and a stream of no namespace keeps its name as it is. Postgres's 63 bytes hold the namespace and
the name together, and a longer name is cut to them. Of two streams that ask for one name, as
`sales.orders` and a stream of no namespace named `sales__orders` do, or whose names are cut
alike, the later takes a hash.

### The catalog

| Table | What it holds |
|---|---|
| `_nurt_epochs` | Each pipeline's fence row: its epoch, and the receipt of the commit that landed last |
| `_nurt_state` | Each pipeline's committed state: its cursors, schemas and names |
| `_nurt_tables` | The tables each pipeline writes, by the path of its stream, its namespace among it: `["orders"]` for a stream of none, `{"namespace":"sales","segments":["orders"]}` for `sales.orders` |
| `_nurt_owners` | The pipeline that created each table, the only one that writes it |
| `_nurt_generations` | A replaced table's generation still being filled |
| `_nurt_segments` | What each session staged, by segment, until a commit publishes or a newer session discards it |

### Beside each table

| Table | What it holds |
|---|---|
| `_nurt_staging__<table>` | Rows staged and not yet published, each with the pipeline, epoch, segment and generation that staged it |
| `_nurt_generation_<generation>__<table>` | A replaced table's next generation, swapped in for the table at the commit that ends it |
| `_nurt_tombstones__<table>` | The keys a change stream deleted, so a change older than the delete is not applied |

The destination indexes a staging table by the epoch and segment its rows were staged in,
`_nurt_segment__…`, while a table appends, and a keyed table and its staging by the key,
`_nurt_key__…`. A staging table that also carries the destination's index by pipeline, epoch and
segment, `_nurt_staged__…`, pays for it on every row staged, and no statement reads it: a
pipeline's open drops it from the staging of each of its tables, by the name the destination
gave it there, and leaves an index of that name the schema holds on another table, as on a
renamed copy of a staging. It does so in the short transaction it gives tables their identity
in, and leaves one whose staging another session holds a lock on to a later open. A commit deletes
from staging what it published and what its abandoned segments staged, once every table is
published, and a newer session of the pipeline drops what an older one staged and never
committed. A commit that staged rows into a table that merges
first runs `ANALYZE` on the staging tables it publishes from, inside its transaction, so Postgres
plans the publish from the rows the commit staged, not from statistics taken before they were
there; it analyzes only the staging of a table its pipeline owns. A table that does not merge is
not analyzed. The cost is small beside the load, but `ANALYZE` waits for a `VACUUM` of the same
staging table. An ordinary autovacuum gives way to a lock request once it has waited
`deadlock_timeout`, a second by default, as the commit's does; a manual `VACUUM`, or an
autovacuum run to prevent transaction ID wraparound, does not. A commit may wait behind one, up
to `timeouts.lock`, and then fails as `lock_timeout`, which the engine retries.

### Columns it adds

| Column | Of which tables |
|---|---|
| `_nurt_load_epoch`, `_nurt_loaded_at` | Every table: the epoch of the session that wrote the row, and when |
| `_nurt_seq` | A table merged by key, keeping history, or of a change stream: the row's place in its stream |
| `_nurt_op`, `_nurt_unchanged` | A change stream's table kept as a log: each change's operation and the columns it left unchanged |
| `_nurt_deleted_at` | A table whose change stream deletes softly: when its row was deleted |
| `_nurt_valid_from`, `_nurt_valid_to`, `_nurt_is_current`, `_nurt_row_hash` | A table keeping history: when each version began and ended, whether it is current, and the hash of its data |
| `_nurt_id`, `_nurt_parent_id`, `_nurt_root_id`, `_nurt_idx` | The tables of a normalized stream: each row's id, its parent's and its root's, and its place in its parent's list |

### Locks

A session serializes what changes a schema with Postgres's advisory locks, held to the end of a
transaction: one of the text `sh.nurt.postgres/<schema>`, which every schema change of the schema
takes, and one of `sh.nurt.postgres:pipeline/<pipeline>/<schema>`, which every catalog change of
a pipeline's sessions takes first. Each is the `hashtextextended` of its text, and shows in
`pg_locks` as an advisory lock. A flush takes neither, so table writers stage at once.

The schema's lock is held for the whole of what takes it. A widen of a column rewrites the table
and its indexes, unless it only grows a `numeric`'s precision, under an exclusive lock that
blocks the table's readers too; a discard deletes all that an earlier attempt staged. While
either runs, every other pipeline of the schema waits for the lock to open a session, change a
table, open a table writer, discard, or drop or swap a table, and so does `check`: each wait ends
at `timeouts.lock` as `lock_timeout`, which the engine retries while its retry policy allows. A
widen of a large table needs `timeouts.statement`, and the engine's `connector_wait`
(`EngineConfig::connector_wait`, 30 minutes by default), raised past how long it takes, or it is
cancelled and tried again from its start. Give a pipeline with large tables a schema of its own.

## Commits

A commit publishes every table its segments staged rows of, in one transaction with its state and
its receipt, then removes from staging what it published and what its abandoned segments staged.
Before it lands, it checks the rows its statements changed against the rows its segments
recorded as staged:

- **An append's insert** inserts the rows its segments staged. Where a row was deleted from its
  staging table behind the destination, or one added there as the commit's own, it inserts
  another count, and the commit is refused as an `Internal` error naming the table and both
  counts. It lands nothing, and no try of it in place finds a row its staging lost, so the run
  ends; the next run discards that staging and stages the rows again. A trigger of the table that
  fires before each row an insert inserts may skip the row, and a rule on its inserts may do
  something else instead, so where the table has either, not disabled, the count is not checked.
  The commit reads that in its transaction once its insert holds the table, when no trigger or
  rule of the table can be made, enabled or disabled until the commit ends.
- **Each delete from staging** deletes the rows the segments it clears recorded, a generation of
  the table at a time; another count is the same `Internal` error. A change stream's commit
  deletes the rows it computed into staging apart, unchecked: no segment recorded them.

A commit empties a staging table that holds nothing a later commit publishes with `TRUNCATE`,
rather than delete the rows it published one by one, which writes each again to the WAL and
leaves it dead for autovacuum. It empties one where:

- the segments it clears name at least 10,000 rows of it: below that, deleting them takes less
  than emptying, whose cost is its own whatever the rows;
- its table's count was checked, which covers the rows it read of its segments where it appends;
- the catalog records no segment of the table that the commit does not clear, as one staged
  after it. A load that commits as it goes flushes the segments queued before each commit, so
  most of its commits find one and delete; its last, and a load that commits once, empty.

Where the commit's segments staged at least 10,000 rows of a table that appends and the catalog
records no other segment of it, the commit's insert reads the staging by a sequential scan, in
the order its rows were staged, rather than through its index: the commit turns
`enable_indexscan` and `enable_bitmapscan` off for its transaction before the insert, and back to
the session's after it.

To empty a staging, the commit takes a lock of it against every other session that fails at
once rather than wait, `LOCK TABLE … IN ACCESS EXCLUSIVE MODE NOWAIT`, in a savepoint, then reads
the catalog again under it, in a statement of its own. Where the table appends, that read also
sums the rows the records of the commit's segments name, against the rows the commit read of
them; where it merges, the commit counts the staging's rows against what its segments recorded,
and fewer is the `Internal` error above. Where another session holds a lock on the staging, as a
flush in flight, a reader, a `VACUUM` or an autovacuum does, where the read under the lock finds
a segment or a row the commit does not clear, or other rows recorded of its segments than it
read, as a flush of one of them that landed after it read them leaves, or where the role lacks
`TRUNCATE` on it, the commit rolls back to the savepoint, which lets go of the lock, and deletes
instead: it never waits to empty, and so never empties rows it did not read, whose delete is the
`Internal` error above. Once the commit holds the lock,
a flush of the table waits for the commit to end, which is milliseconds after the emptying, and
for a table that merges also its count, a scan of the whole staging under the lock, about 45 ms
in a commit of a million staged rows on the server of the
[performance paper](perf/destination.md#a-merge); the flush then stages into the
emptied table. A flush of another table does not wait.

Emptying rests on a commit's transaction reading each statement on a snapshot of its own, as at
`READ COMMITTED`, which every transaction of the destination's runs at, whatever the database's
`default_transaction_isolation`: on a snapshot taken as the transaction began, the read under
the lock would miss a flush that committed after it, and the commit would empty that flush's
rows.

## Readers

The destination's role owns the tables it creates, so another role reads them only by a grant.
Grant it as the role creates them, by the role's default privileges in the schema, which the role
itself, a member of it or a superuser sets; the schema's owner may not:

```sql
ALTER DEFAULT PRIVILEGES FOR ROLE nurt_loader IN SCHEMA loads GRANT SELECT ON TABLES TO analyst;
```

This grants the destination's own tables too, staging and catalog, which hold nothing a reader
needs.

- **A replace load makes a new table.** Each load of a `replace` stream fills a new generation
  table, and the commit that ends it drops the table and renames the generation to it. A grant,
  an index, a trigger or a row security policy made by hand on the table goes with it; the
  default privileges above are applied to each generation as it is created, so they carry over.
- **A view blocks a drop.** Postgres does not drop a table a view or another object depends on,
  so a replace's swap, and the drop of a table whose stream is reset or removed, fail as a
  `Config` error coded `table_has_dependents`, and the run ends. Drop such a view before the load
  and create it again after it, or have it read a table that appends or merges.
- **A view does not block a widen.** Postgres does not change the type of a column a view or a
  rule reads, or a trigger's or a policy's definition names: the destination answers such a
  widen as a `Data` error coded `schema_conflict`, and the engine keeps the column as it is and
  routes the values it cannot hold to a variant column, as it does any widen the destination
  cannot make ([types](types.md#widening-a-column)).

## Publications

A database that feeds logical replicas or change data capture, such as Debezium, has a
publication. Postgres refuses to delete from a table that a publication publishes deletes of, or
to update one it publishes updates of, unless the table has a replica identity: a primary key, an
index named as its identity, or `REPLICA IDENTITY FULL`. It refuses whatever the server's
`wal_level`.

- **Every table the destination creates has `REPLICA IDENTITY FULL`.** None of them has a key:
  no key fits a staging table, the tombstones or `_nurt_segments`, and a table that merges keeps
  its key in an index that is not unique, so a table that appended may take a merge. Each is
  given all its columns as its identity in the transaction that creates it: its staging tables,
  tombstones and `_nurt_segments`, and the table of every write mode, child tables and a replaced
  table's next generation among them. So a publication of every table, `FOR ALL TABLES`, or of
  the destination's schema, `FOR TABLES IN SCHEMA`, takes every load.
- **What it costs.** At `wal_level = replica`, nothing. At `logical`, Postgres logs the whole old
  row of each row deleted from or updated in such a table, whether or not a publication takes
  the table: each staged row once more, as the commit that publishes it deletes it from a
  staging it does not empty ([Commits](#commits)), in every write mode, an append's too, or as
  an abandon or a discard deletes it; a staging emptied logs no row, and needs no identity to be
  emptied under a publication of deletes; each row of a table that
  a merge replaces, a change stream deletes or a history closes; the children a nested merge
  replaces; and the rows emptying a replaced table deletes.
  Deleting a million rows of about 100 bytes logged about 62 MB more and took 0.2 to 0.3 s more
  on Postgres 18 ([the engine's ADR 0028](https://github.com/nurt-sh/nurt/blob/70e8eec8cd2bfd256c598263575386738cf699c3/docs/adr/0028-portable-sqlgen.md)). A key the destination added instead would cost
  every load at every `wal_level`.
- **A table without its identity is given it at the next open.** A table of the destination's
  with the default identity and no primary key has none until a session of its pipeline opens.
  The open first reads the tables of the schema without an identity, beside the staged indexes it
  drops ([Beside each table](#beside-each-table)), in one round trip that waits for no lock;
  where it finds any, it gives `FULL` to each table of its pipeline that has the default identity
  and no primary key, and then to
  `_nurt_segments`, in a transaction of its own before the session's, and goes on without
  waiting for any: changing a table's identity takes a lock that waits for every reader of the
  table, as a report's query is, and for every flush, so a table another session holds is left
  to a later open. An autovacuum or an autoanalyze of the table holds it too. An open that does
  not wait never makes it give way, as a lock request that waited `deadlock_timeout` would, so
  the table is left for as long as the vacuum runs, and under a publication each run meanwhile
  fails as `identity_pending`, the staging tables and the merged tables, the largest and most
  vacuumed, most likely. The refusal's hint gives the statement that settles it,
  `ALTER TABLE … REPLICA IDENTITY FULL`: run by hand, it waits for the lock, so an ordinary
  autovacuum gives way to it; one run to prevent transaction ID wraparound does not, and the
  statement waits for its end. While it waits, every later reader and writer of the table queues
  behind it, so run it after a short `lock_timeout`, as `SET lock_timeout = '1s'`, and again
  until it lands. A table a user gave a key, `NOTHING` or an index keeps it, and
  another pipeline's tables are left to its own open. Giving a table its identity takes its
  owner, the destination's role.
- **What is still refused.** Where a publication takes the deletes of a table of the
  destination's that has no identity, or its updates where the destination updates it, the
  destination refuses as one of two, each as soon as it can tell:
  - a table left without its identity, as an open finds one another session held: `Transient`,
    coded `identity_pending`, which the engine retries. `check` passes over it, since an open
    gives it one.
  - a table whose identity was taken from it, `NOTHING`, an index that is gone or not valid, or
    a key Postgres checks only as a transaction ends: `Config`, coded
    `publication_needs_identity`, its hint the statement that gives it one, as
    `ALTER TABLE "loads"."_nurt_segments" REPLICA IDENTITY FULL`.

  The destination's own tables, which every pipeline's commits and discards delete from, and of
  which it updates `_nurt_epochs` and `_nurt_tables`, are checked by `check` and by every open,
  before anything is discarded; an open refuses `identity_pending` only for its own pipeline's.
  A table that merges is checked as its table writer opens, for its deletes, or its updates where
  it keeps history. An append changes no row it published, and history deletes none, so neither
  is refused for what it never does. What no check can see is told where Postgres refuses it,
  `55000`, as a commit, a discard, a schema change or a table writer deletes or updates: the
  children a nested merge replaces, from a child table that staged nothing in the run; the rows
  ending a replaced table's generation deletes from it, where the generation's table does not
  stand; and any change under a publication made, or of a table whose identity was taken, while
  a run loads, a table's registration in `_nurt_tables` among them. Postgres names the table only
  in its message, which may be translated, so the destination tells it by the refused statement,
  its own: the table and the change the statement names as it begins, `DELETE FROM`, `UPDATE`,
  or an `INSERT` whose conflicts update. Where a publication of that change takes that table
  without an identity, the destination answers as above, with Postgres's error as the answer's
  source; a table left without one it gives its identity first where no other session holds it,
  so the commit, which the engine sends again on the same session, lands, as does the discard of
  the session the engine opens again.
- **Publish what is replicated by name.** A publication of every table, or of the schema, takes
  the destination's own tables too, and its subscribers receive them: every staged row, inserted
  then deleted, the catalog's rows as each commit changes them, and each new staging table and
  generation. Leave the destination's schema out of the publication, and name each of its tables
  a replica needs:

  ```sql
  CREATE PUBLICATION replicas FOR TABLE loads.orders, loads.customers;
  ```

  Tables of other schemas may be published by schema, `FOR TABLES IN SCHEMA app`. A table must
  exist to be named in a publication, and the destination creates it at its stream's first load:
  load once, then add it to the publication.
- **A replaced table cannot be followed by a publication.** Each load of a `replace` stream
  fills a new table, then drops the table and renames the new one to it, and Postgres sends no
  change of schema. Under a publication that names the table, the rows of the load never reach a
  subscriber, and the renamed table is in no publication that named the old one. Under one of
  every table or of the schema, the new table is published as it fills, so its rows reach
  subscribers as inserts into a `_nurt_generation_…` table, which a subscriber lacks, as it lacks
  a staging table, and the renamed table stays published. Replicate a table that appends or
  merges.
- **Staging rows reach subscribers.** Staging tables are ordinary tables, logged as every table
  is. Under a publication that takes them, each staged row is sent to the publication's
  subscribers as an insert into its staging table, beside the insert of the row its commit
  publishes. Where the commit deletes it from staging and the publication publishes deletes, it
  is sent again as a delete, the whole row; where the commit empties the staging and the
  publication publishes truncates, as one does unless its `publish` leaves them out, a
  `TRUNCATE` of the staging table is sent, which a subscriber applies to the whole of its copy of
  the table, and which reaches no table but the staging. On Postgres 18, under
  `FOR ALL TABLES WITH (publish = 'insert')`, a thousand rows
  staged and published were sent as a thousand inserts into each, and a Postgres subscriber that
  lacked the staging table stopped applying the subscription,
  `logical replication target relation "public._nurt_staging__events" does not exist`. The
  destination creates a staging table at each stream's first load, so leave its schema out of the
  publication.
- **What still fails untyped.** A refusal with `55000` stays an `Internal` error where the
  statement it refused deletes from or updates no table of the destination's that lacks an
  identity under a publication of that change, as where a user's trigger raises it as rows are
  inserted, or where the read that would tell it fails. So too where another session gave the
  table its identity between the refusal and that read, though the commit sent again would
  land. Nor does the destination model a publication's column list: every column of a table it
  creates is its identity, and Postgres 15 and 19 were seen to refuse each of a merge's deletes,
  under a publication of deletes, and each of a history's updates, under one of updates, with
  `42P10`, an `Internal` error, where the publication lists some of the table's columns, or all
  of them. A publication of a merged table's deletes, or of a history's updates, takes no column
  list.

## What each write mode makes

A stream's write mode decides what a commit does with what was staged. Each commit is one
transaction at `READ COMMITTED`, with `synchronous_commit` at least `on`, so a reader sees all of
a commit or none of it, and the engine has a commit's receipt only once Postgres says it is
durable: a server whose setting waits for less, `off`, `local` or `remote_write`, waits as `on`
does for the commit, and one set to `remote_apply` keeps it.

| Write mode | What the table holds |
|---|---|
| `append` | Every row of every load: a commit inserts its rows |
| `replace` | The rows of the last load: each load fills a new generation, and the commit that ends it drops the table and renames the generation to it |
| `merge` | One row a key: a commit deletes the rows of each key it holds and inserts the newest staged for it. The key is indexed, not unique, so a table that appended may take a merge |
| `history` | Every version of each key: a changed row closes its key's current version, setting `_nurt_valid_to` and clearing `_nurt_is_current`, and opens another; an unchanged one opens none |

A change stream, read with `read: cdc`, is merged by key or kept as a log of every change. Merged,
its deletes are hard, removing the row; soft, setting `_nurt_deleted_at`; or ignored, as its
`deletes` says, and a truncate deletes as they do, or is ignored, as its `on_truncate` says. An
update that leaves columns unchanged changes only the others. The example
[`postgres/load`](../../../examples/postgres/load) loads a stream in each of the four modes.

A merged change stream's table holds at most 829 columns where its deletes remove rows or are
ignored, and 826 where they mark them, with a key of one column, the columns the destination adds
counted. A commit reads the columns its updates left unchanged in one statement, whose select
list holds about twice the table's columns, and Postgres takes at most 1,664 in one; reading them
a column at a time instead would take a window of the statement for each, past the 64 the engine
allows. A wider table is refused when its table writer opens, before any of its rows is staged,
as a `Data` error coded `limit_exceeded` that names the columns of a change stream's table, at
829 or 826, and the columns the table holds; the table keeps the rows it holds. Every other
table, a change stream's history and its log among them, is held only to Postgres's own limit of
a table's columns ([limits](#limits)).

## Errors

An error's kind tells the engine what to do, and its code tells an operator what happened. Where
the operator can mend it, its hint says how, apart from its message: the `GRANT` a role lacks,
which names the schema or the table as SQL does and leaves the role, a part of the credentials,
for the operator to name, as it ends `TO <role>`, the SDK's placeholder; the statement that gives
a table its identity; the setting that accepts
what was refused. The engine's report and the command line carry the hint as the destination's
own words. Postgres's own message is kept only where its class names schema objects and
conditions; any other is described by its `SQLSTATE` and the name of its condition, since
Postgres's text may quote a value. No error, nor its hint, holds a secret or any part of a
connection string.

A server words its refusal of a login with the role or the database the connection logs in as,
which are parts of a connection string, so a refused login is never told in the server's words:
only its `SQLSTATE` and the name of its condition, such as `28P01 invalid_password`, and, for a
role that lacks `CONNECT` on the database, the grant to make, in its hint. The configuration's own
debug output names no part of a connection either.

A client certificate the server does not trust ends the TLS handshake, `tls_handshake_failed`,
with the server's alert named, such as `UnknownCA`: under TLS 1.3 the alert arrives at the login's
first read, after the destination's side of the handshake is done. A role that must log in by
certificate and presents none, or one for another name, is refused as `login_failed`.

A `Transient` error is one a retry mends: the engine sends a commit refused so again on the same
session, then retries the run in a new attempt, while its retry policy allows. Every other kind,
`Config`, `Auth`, `Data`, `Fenced` and `Internal`, ends the run, but `schema_conflict`, which the
engine answers by keeping the column as it is. A code marked SDK is `nurt_connector`'s, which
every connector refuses alike with, given by the destination itself or by the SDK's planner on its
behalf; the rest are the destination's own, those of its configuration and its connection among
them, which it shares with [the source](source.md#errors). The protocol's codes and the host's,
as `connector_lost` or `deadline_exceeded`, are the same for every connector, and
[the engine lists them](https://github.com/nurt-sh/nurt/blob/70e8eec8cd2bfd256c598263575386738cf699c3/crates/nurt-connector/src/codes/protocol.rs):
this table leaves them out. The codes are grouped by what they concern: the configuration, the
connection, the tables and commits, the values and changes written, and the server's refusals a
retry mends. A code met in more than one place, as `limit_exceeded`, stands once, and its row says
each place. One row carries no code: an `Internal` error.

| Code | Kind | What it means | What to do |
|---|---|---|---|
| `config_invalid` (SDK) | `Config` | A field the configuration does not have, or a value of the wrong kind or out of its type's range, as `writers: 0` | Mend the field the message names ([configuration](#configuration)) |
| `connection_missing` | `Config` | Neither `dsn` nor `host` is given, or neither names a user | Give `host` and `user`, or a `dsn` that names both |
| `connection_ambiguous` | `Config` | A `dsn` beside a field of the connection; a `dsn` whose `sslmode` is weaker than `tls.mode`; `tls.ca` with `tls.mode` `require`; TLS material, or `login.channel_binding` `require`, with `tls.mode` `disable` | Give one of the `dsn` and the fields; drop the `sslmode`; use `verify-ca` or `verify-full`; or drop the TLS material or the channel binding ([refused configurations](#refused-configurations)) |
| `dsn_invalid` | `Config` | A `dsn` that is not such a URL as [the connection](#the-connection) says, or holds a parameter other than one `sslmode` | Write it as [the connection](#the-connection) says |
| `plaintext_refused` | `Config` | `tls.mode` `disable` without `allow_plaintext` | Give the server a certificate; or, for a server on a network you trust alone, set `allow_plaintext` |
| `tls_ca_missing` | `Config` | `tls.mode` `verify-ca` without `tls.ca` | Set `tls.ca`, or use `verify-full` |
| `client_identity_incomplete` | `Config` | `tls.client_cert` without `tls.client_key`, or the reverse | Give both |
| `tls_material_invalid` | `Config` | TLS material that is not PEM of the kind its field holds | Give its PEM text, or a `${file:…}` reference to it |
| `schema_reserved` | `Config` | A `schema` that starts with `pg_`, or is `information_schema` | Name a schema of your own |
| `connection_lost` (SDK) | `Transient` | The server could not be reached, or not within `timeouts.connect`, or the connection ended: lost, its backend terminated, or the server shutting down or starting | Where it lasts, check the host, the port and the network between |
| `too_many_connections` (SDK) | `Transient` | The server holds as many connections as it allows | Lower `writers`, or raise the server's `max_connections` |
| `tls_unavailable` (SDK) | `Config` | The server offers no TLS where the configuration requires it | Turn the server's `ssl` on |
| `tls_untrusted` (SDK) | `Config` | The server's certificate does not verify: against the roots it is checked against, or, under `verify-full`, for the host name dialled | Name the roots that sign it in `tls.ca`, and reach the server by a name its certificate holds |
| `tls_handshake_failed` (SDK) | `Config` | The server ended the TLS handshake, its alert named: it refused the client's certificate, or shares no protocol version with the connector | Present a certificate the server's CA signs |
| `login_method_refused` (SDK) | `Auth` | The server asked for an MD5 login, or for the password in the clear, which `login` does not allow | Store the role's password as `SCRAM-SHA-256`, or allow the method by name |
| `login_failed` (SDK) | `Auth` | The server refused the login, told by its `SQLSTATE` and condition alone, as `28P01 invalid_password`: a wrong password, no line of `pg_hba.conf` that admits it, a role that must log in by certificate presenting none, or one for another name; or the server asked for a password the configuration lacks | Check the role, its password and the server's `pg_hba.conf` |
| `database_missing` (SDK) | `Config` | The database does not exist | Name one that does |
| `server_encoding_unsupported` (SDK) | `Config` | The database stores text in an encoding other than UTF-8 ([the database](#the-database)) | Load into a database that stores UTF-8 |
| `search_path_overridden` | `Config` | The session's bare names reach a schema other than the configured `schema`, which the destination's sessions set, as behind a pooler in transaction mode | Connect directly, or through a pooler in session mode |
| `permission_denied` (SDK) | `Auth` | The role may not do what the destination needs: log in, lacking `CONNECT` on the database; use or create in its schema; read or write a table of a catalog another role made; or give a table of its pipeline whose ownership was moved to another role its replica identity ([the role](#the-role)) | The `GRANT` its hint gives, which ends `TO <role>` for you to name the role; at a login the hint says in words to grant `CONNECT` on the database; a statement the server itself refuses, `42501`, carries no hint |
| `schema_missing` (SDK) | `Config` | The schema does not exist | Create it, or name one that does |
| `table_name_clash` (SDK) | `Config` | A table takes a name the destination keeps for its catalog, or two tables would share the tables derived from their names, which the destination cuts to 63 bytes | Rename or move the table that takes the name; or give the streams names that differ within 63 bytes |
| `table_owned` (SDK) | `Config` | The pipeline names a table another pipeline created, which only that pipeline writes ([the catalog](#the-catalog)) | Load the stream into a table of another name, or in another schema |
| `table_unowned` (SDK) | `Config` | A table the pipeline would change belongs to no pipeline: one the database holds under its name that no pipeline created, or one whose staging table is gone, as where it was dropped since its table writer opened; and, to a read back, which certification asks of the destination, a table no pipeline owns | Load into a table of another name, or drop the table that holds the name; for a dropped table, run the pipeline again |
| `table_name_reserved` (SDK) | `Config` | A read back, which certification asks of the destination, of a name the destination keeps for itself | Read back a table a pipeline published |
| `column_name_reserved` (SDK) | `Config` | A stream's column named as one the destination keeps beside a table's own, `_nurt_…` ([columns it adds](#columns-it-adds)) | Rename the column at the source, or leave it out of the stream with its `exclude` |
| `column_unstaged` (SDK) | `Data` | A merge's commit into a table that holds a column its staging lacks, as one added to the table outside the pipeline, which the merge would empty: the commit publishes nothing | Drop the column added outside the pipeline, or load into a table of another name |
| `table_has_dependents` | `Config` | A view or another object depends on a table that a replace's swap, or the drop of a table whose stream is reset or removed, would drop ([readers](#readers)) | Drop the view before the load, and make it again after |
| `publication_needs_identity` | `Config` | A publication takes the deletes, or the updates the destination makes, of a table of the destination's whose replica identity was taken from it ([publications](#publications)) | The statement its hint gives, which gives the table its identity |
| `identity_pending` | `Transient` | A publication takes the deletes, or the updates the destination makes, of a table of the destination's that an open could not give its identity, as one another session held ([publications](#publications)) | Nothing where the retry mends it; where a vacuum holds the table, the statement its hint gives, after a short `lock_timeout` |
| `commit_stale` (SDK) | `Fenced` | A commit that expects another commit landed than the last that did, as the pipeline's fence row records it, as a copy of a commit that a later one overtook does: it publishes nothing | Nothing: the run ends, and the next resumes from what landed |
| `server_read_only` (SDK) | `Transient` | The server takes no write, as a standby does until it is promoted | Point the destination at the primary; a standby promoted, or a host name that moves to the new primary, ends it within the retry policy |
| `column_missing` (SDK) | `Data` | A batch holds a column its table, or the table's staging, lacks | Report it, with the run's report: the engine adds a column before it writes one |
| `type_unstorable` (SDK) | `Data` | A batch's column of an Arrow type its table's column does not hold, or a column declared as a type the destination does not write ([types](types.md#refused-values)) | Change the column back to the type the destination made it, or load into a table of another name |
| `text_unstorable` (SDK) | `Data` | Text holding a NUL, or JSON escaping one ([types](types.md#refused-values)) | Remove the NUL from the source's text |
| `value_out_of_range` (SDK) | `Data` | A value past what its column holds, as a date or a timestamp outside Postgres's range, a time of day outside a day, a decimal of more digits than its column holds, or a JSON number past `numeric`'s range in a `jsonb` column ([types](types.md#refused-values)) | Mend the value in the source, or leave its stream out of the pipeline |
| `value_unrepresentable` (SDK) | `Data` | A time or a timestamp finer than a microsecond ([types](types.md#refused-values)) | Load it at microseconds, or as text |
| `schema_conflict` (SDK) | `Data` | A widen of a column a view or a rule reads, or a trigger's or a policy's definition names, which Postgres does not make ([readers](#readers)) | Nothing: the engine keeps the column as it is, and routes the values it cannot hold to a variant column ([types](types.md#widening-a-column)) |
| `value_refused` (SDK) | `Data` | The server refused a value, or a constraint it broke, told by its `SQLSTATE` and condition; or a value past a limit of Postgres's own, as a merge key longer than the 2,704 bytes a row of an index holds, in Postgres's words, which name the index and not the value | Mend the value in the source, or shorten the merge key ([limits](#limits)) |
| `limit_exceeded` (SDK) | `Data` | A table wider than Postgres holds beside its staging, 1,596 columns, or 1,595 for a change stream's history, as it is created or gains a column ([limits](#limits)); a merged change stream's table of more than 829 columns, or 826 where its deletes mark rows, as its table writer opens ([what each write mode makes](#what-each-write-mode-makes)); or a row of more than 1,000,000,000 bytes of text and bytes. Its error carries the limit and what passed it | Leave columns out of the stream with its `exclude`; or shorten the row's largest values |
| `merge_key_invalid` (SDK) | `Data` | A table merged by a key that names no column, or one its table or its rows lack | Report it, with the run's report: the engine checks a stream's key before it writes |
| `merge_key_missing` (SDK) | `Data` | A row of a table merged by key, other than a truncate, that lacks one of the key's columns | Report it, with the run's report: the source sent it |
| `merge_key_null` (SDK) | `Data` | A row of a table merged by key, other than a truncate, that holds a null in one of the key's columns | Fill the key's nulls at the source, or merge by another key |
| `sequence_missing` (SDK) | `Data` | A row of a table merged by key, or of a change stream, that has no sequence, which orders its key's rows | Report it, with the run's report: the source sent it |
| `op_invalid` (SDK) | `Data` | A change of a change stream that names no op, or none a change stream has | Report it, with the run's report: the source sent it |
| `deletion_untimed` (SDK) | `Data` | A delete or a truncate of a change stream kept as history whose deletes are soft that says no time it was deleted at | Report it, with the run's report: the source sent it |
| `flags_invalid` (SDK) | `Data` | A change whose flags of the columns it left unchanged are no bitmap of bytes | Report it, with the run's report: the source sent it |
| `flag_on_key` (SDK) | `Data` | A change that flags its key or its sequence, which every change sets, as left unchanged | Report it, with the run's report: the source sent it |
| `flag_on_missing_column` (SDK) | `Data` | A change that flags as left unchanged a field that is no column of its table | Report it, with the run's report: the source sent it |
| `serialization_failed` (SDK) | `Transient` | The server aborted a transaction so that another could go on | Nothing: the retry mends it |
| `deadlock` (SDK) | `Transient` | The server aborted a transaction to break a deadlock | Nothing: the retry mends it |
| `lock_timeout` (SDK) | `Transient` | A lock not had within `timeouts.lock`, as where a long query holds a table a commit, a table writer or `check` locks ([locks](#locks)) | Raise `timeouts.lock`, or give a pipeline with large tables a schema of its own |
| `statement_timeout` (SDK) | `Transient` | A statement past `timeouts.statement`, or one cancelled, as `pg_cancel_backend` cancels it | Raise `timeouts.statement` |
| `transaction_timeout` (SDK) | `Transient` | A transaction past the `transaction_timeout` a role or a database sets, on Postgres 17 and later | Raise the role's or the database's `transaction_timeout`, or unset it |
| `transaction_aborted` | `Transient` | A statement sent into a transaction an earlier error aborted, where the driver lost that error | Nothing: the retry mends it |
| `statement_stale` (SDK) | `Transient` | A statement a connection keeps prepared that the server refuses for what it was prepared against, as where a column of the destination's catalog was altered during a run | Nothing: the retry prepares it again |
| `disk_full` (SDK) | `Transient` | The server's disk is full | Free the server's disk |
| `out_of_resources` (SDK) | `Transient` | The server is out of memory, out of the shared memory it keeps locks in, or past another limit it is configured with | Lower `writers`, or give the server more |
| None | `Internal` | A refusal of the server's that no code names, as `XX000 internal_error`, or `54011` for a table that a column dropped by hand took past Postgres's 1,600 columns; the driver's own failure, as a login whose messages are not the protocol's; or the destination's own internal error: a commit whose insert or delete changed another count than its segments recorded, or whose staging of a table that merges holds fewer of its rows than they recorded ([commits](#commits)), a bug of the destination's, or a change behind it that no other kind tells | Read the message, which names the `SQLSTATE` where the server refused, and report the rest |

A destination pointed at a standby, or at a primary that a failover made one, fails `check` and
every write as `server_read_only`, which the engine retries: a standby that is promoted, or a host
name that moves to the new primary, ends it within the retry policy. A value past a limit of
Postgres's own, such as a merge key longer than the 2,704 bytes a row of an index holds, is
`value_refused`, in Postgres's words, which name the index and not the value. A server out of
memory, out of the shared memory it keeps locks in, or past another limit it is configured with,
is `out_of_resources`, which the engine retries, as the server's other sessions end their work.

A lost connection fails every later call of its session, and the engine's next attempt opens a
new one. A statement sent into a transaction that an earlier error aborted is
`transaction_aborted`, which the engine retries. The destination classes each error where it
arrives, so this one comes only where the driver lost the earlier error, as tokio-postgres can
lose a statement timeout that passes between the messages of a statement's preparation. A commit
whose answer was lost is decided by the next session's open, which reads the
pipeline's fence row: the engine counts the commit once whether it landed or not.

A statement a connection keeps prepared (see [Connections](#connections)) that the server
refuses for what it was prepared against is `statement_stale`, which the engine retries: its
rows' types changed since, or the types its values were bound as no longer fit, as where an
operator altered a column of the destination's catalog during a run, or the server no longer
holds it, as where `DEALLOCATE` or `DISCARD ALL` was sent on its session. Such a statement binds
only the destination's own values: names, epochs, segments, counts and the receipt, never a
row's or a state record's, so a value the server refuses there is not the data's. The
connection lets go of every statement it kept, every other connection of the destination lets
go of its own before it next uses one, and the next try prepares each again: a value the new
types refuse is then refused before it is sent.

## Limits

- **One schema.** A pipeline's tables, and the destination's own, land in the single schema its
  configuration names. Another schema takes another destination.
- **Names** are kept as given, case included, up to 63 bytes, any character, since Postgres
  would cut a longer one silently: the engine cuts a longer stream's or column's name to 63 bytes
  itself, and adds a hash where two cut names would meet. The engine keeps its columns' names,
  `_nurt_…`, and the destination keeps tables whose names start with `_nurt_` or `pg_`.
- **Lists and structs land as JSON,** not as Postgres arrays or composite types, and a type
  outside the type table as the [types](types.md) page says.
- **Values** are stored as themselves or refused, never rounded, cut or moved to another zone;
  the [types](types.md) page has the refusals and their codes.
- **Staging is logged.** Staging tables are ordinary tables, so a load writes its rows to
  Postgres's write-ahead log twice, staged and published.
- **A table** has at most 1,600 columns in Postgres, and its staging adds four of its own, and
  one more for a change stream's history, which stages each change's op. So a table of up to
  1,596 columns, the ones the destination adds among them, or 1,595 for a change stream's
  history, stages and publishes; a merged change stream is held to fewer, 829 or 826, as
  [above](#what-each-write-mode-makes). A wider table is refused where it is created or gains a
  column, before anything is written, as a `Data` error coded `limit_exceeded` that names the
  columns of a table, at 1,596, or 1,595 for a change stream's history, and the columns it would
  hold. Postgres counts a column dropped from a table toward its 1,600 too, which the destination
  cannot see: a table, or a staging, that a column was dropped from by hand can still be refused
  by Postgres where it gains a column, or where its staging is created, as an `Internal` error
  with no code: `54011: tables can have at most 1600 columns`.
- **A row** holds at most 1,000,000,000 bytes of text and bytes, short of Postgres's own limit of
  a row: a longer one is refused before anything is written, as a `Data` error coded
  `limit_exceeded` that carries the limit. A `jsonb` value counts by its text, and Postgres's form of it can be larger, so a row
  near the bound can still pass Postgres's limit, which it refuses as an internal error, `XX000`.
- **A merge key** is indexed in its table and its staging by a btree, whose entry holds at most
  2,704 bytes: a key past that once compressed, as a long text of no repeats, is refused by
  Postgres in the flush as `program_limit_exceeded`, `54000`, a `Data` error coded
  `value_refused`.

## Placement

The destination runs wherever the engine places a connector:

- **In process,** compiled into the embedding program, with its access.
- **Spawned,** from its binary, `nurt-connector-postgres`, which a host finds by that name in its
  connectors' directory. On Linux the host spawns it in its sandbox, where it reaches the server
  only with the network grant: `access: { network: true }` on the destination, which the host
  allows with `--allow-network` or `Host::allow_network`. The network grant shares the host's
  whole network namespace with the destination: every interface and route, the host's loopback
  services and the abstract Unix sockets of that namespace, and, read only, the host's files
  that resolve names and its trusted certificate authorities. Where that is too much, place the
  destination remotely. On macOS, which has no sandbox, a spawned binary runs only as a trusted
  one, with the host's access.
- **Trusted,** spawned with the host's own access, where the host trusts its binaries.
- **Remote,** its binary listening over mutual TLS on a machine or in a container of its own,
  which is its isolation, reached at the `grpcs://` endpoint the document names:
  `nurt-connector-postgres --listen 0.0.0.0:7443 --tls-cert … --tls-key … --tls-client-ca …
  --tls-allow-host …`, as the engine's README says of every listening connector.

The destination is certified in process, spawned and listening: every destination clause passes,
and over the wire `K-DESTINATION` and every protocol clause but two, which do not apply:
`P-ROLE`, since the binary serves the source too, and `P-CREDIT`, since a destination grants
credit and spends none.
