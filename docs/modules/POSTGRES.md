# PostgreSQL module

`postgres` performs a logical PostgreSQL copy with pure-Rust catalog
introspection and binary `COPY`; it never calls `pg_dump`.

**Supported majors.** Major 10 is the enforced minimum (`MIN_PG_MAJOR`): an
older server is refused at connect. There is no enforced upper bound. The CI
matrix runs 10–19 same-major plus the cross-major pairs `10:18`, `12:16`,
`14:17`, `16:18`, `10:19` and `18:19`; a newer major is accepted and, because analysis fails on
any catalog object this build cannot reproduce (see below), a version that
introduces something new refuses rather than certifying a partial copy.

**PostgreSQL 19** is covered as a source and as a destination. Two things are
specific to it:

- its new `oid8` type is a plain 64-bit number and is copied like any other
  column; its new `regdatabase` type is a `reg*` type and is refused with the
  others (below);
- it ships `btree_gist` as version 1.9 alone — the scripts of 1.2 to 1.8 are
  gone — so a plan from an older major that installs `btree_gist` is refused at
  preflight (`extension btree_gist version 1.8 is not available on the
  destination (available: 1.9)`) until the destination is given
  `--extension-version default` (see *Extension versions*). The restore is then
  certified with the substitution reported as a deviation.

Database encoding and locale are restored independently of the destination
cluster defaults. The module uses `template0` automatically and preserves the
database locale provider using the catalog and DDL available in each supported
major (`libc` on 10–14, ICU metadata on 15+, ICU rules on 16+, and `builtin` on
17+).

## Captured and restore order

The source captures cluster roles, memberships (with each grant's `INHERIT` and
`SET` options on PostgreSQL 16+), databases with their settings — database-wide
and per role (`ALTER ROLE … IN DATABASE … SET`) — schemas, extensions,
tables, sequence state, table data, constraints, indexes, grants and ownership
metadata, together with the comments carried by each of them — including
comments on constraints and on indexes — and the relation options of views and
materialized views (`check_option`, `security_barrier`, storage parameters).
Relations an extension registered with `pg_extension_config_dump` are captured
as extension configuration tables: the relation itself is recreated by `CREATE
EXTENSION`, but the rows matching the extension's registered condition are user
data and are streamed and restored (PostGIS `spatial_ref_sys` is the usual
case). The destination clears exactly that scope — `DELETE` with the registered
condition, `TRUNCATE` when the extension registered none — before loading the
source's rows, so the rows `CREATE EXTENSION` inserted are replaced rather than
merged with. The registered condition is the extension's own SQL, run by the
backup role on the source, so it passes the read-only guard like every other
statement: comparisons, `BETWEEN`, `IN (…)`, `NOT (…)` (PostGIS's shape) pass;
a condition that calls a function outside the guard's allowlist is refused,
naming the function, rather than run. A
materialized view the source left unpopulated (`WITH NO DATA`, never refreshed)
is restored unpopulated: refreshing it would hand the destination rows the
source does not have. The destination restores in dependency order: roles and databases,
pre-data DDL, streamed table data, then post-data constraints/indexes, sequences
and grants. Source reads are read-only; data streams straight into the tunnel.

## Roles that already exist on the destination

Roles are cluster-wide, so a destination nearly always has some of the plan's
roles before the restore — first of all its bootstrap superuser. The official
image started with `POSTGRES_USER=odoo` makes `odoo` the role `initdb` creates
(OID 10), with every attribute, `REPLICATION` and `BYPASSRLS` included; the
source's `odoo`, made with `createuser -s odoo`, has neither. Up to 1.8.0 a
role that existed kept whatever it had — `CREATE ROLE` failing with
`duplicate_object` was swallowed and nothing else was emitted — so the restore
moved every byte and then failed the read-back with
`catalog.roles["odoo"].replication source=false destination=true`.

The role phase (`roles.rs`) now runs in three steps:

1. **Probe.** Read the plan's roles that exist on the destination, flagging
   the bootstrap superuser, the restoring account and whether it is a
   superuser; on PostgreSQL 16+ also the memberships among the plan's roles,
   one row per grantor. The preflight runs the same probe and reports each
   existing role (`check=role:<name>`) and what it will be given.
2. **Reconcile.** `CREATE ROLE` for an absent role; for an existing one, one
   `ALTER ROLE … WITH <attribute>` per attribute that differs (a missing
   `VALID UNTIL` is given as `'infinity'`), `ALTER ROLE … RESET ALL` and the
   source's settings, the comment (or `IS NULL`), and the memberships among
   the plan's roles: one the source does not have is revoked (`GRANTED BY` its
   grantor on 16+), one it has is granted or given the source's options. On
   16+ the restore's own grant is updated in place with `GRANT … WITH ADMIN x,
   INHERIT y, SET z` — `REVOKE ADMIN OPTION FOR` refuses with `dependent
   privileges exist` when the grantor is the member itself, which is what a
   superuser's grant to the bootstrap superuser is — and another grantor's row
   that differs is revoked. Passwords are never touched.
3. **Apply and re-probe.** Each statement runs on its own. One the server
   refuses (for instance PostgreSQL 16+ refusing to demote the bootstrap
   superuser) does not fail the restore: the field it was for is recorded as
   kept. A closed connection or a non-server error still fails it. Afterwards
   the roles are probed again and every field that still differs from the
   source is recorded as kept too.

**Guarded fields.** A few changes would break the cluster or the restore
itself, and are never attempted:

- the restoring account and the bootstrap superuser keep `SUPERUSER`, `LOGIN`
  and no expiry: the restore would lose its privileges halfway, or the cluster
  its administrator;
- a restoring account that is not a superuser also keeps `CREATEDB`,
  `CREATEROLE`, `INHERIT`, `BYPASSRLS`, an unlimited connection limit and its
  memberships — what the restore runs on.

**How a kept field is certified.** Each kept field is a `Kept { field,
message }`. The preflight names it (`check=role_kept`), the role phase logs it
as a `WARN`, and the read-back accepts the destination's value for **exactly
that field of that role** (`accept_kept`): the expected value is copied over
the actual one before the comparison, and the field is reported as a
`deviation:` on `RESTORE VERIFIED` and `BACKUP VERIFIED`. Every other field
of the role, and every role the restore created, must read back exactly as on
the source. Setting values are never logged, only their names.

Before the comparison both catalogs' roles and memberships are sorted by a
byte order of their own: the two clusters may
collate names differently, and an `ORDER BY` in the catalog query would make
the same set compare as different.

The live proof is `e2e/postgres_existing_roles.sh` (T-PG-ROLES-*): a
`POSTGRES_USER=odoo` destination with pre-existing roles whose attributes,
settings, comments and memberships differ from the source's, on every major and
cross-major.

## Extension versions

An extension is restored at the source's exact version. The destination's
preflight checks every extension against `pg_available_extension_versions` and
refuses the plan when that version is absent — `CREATE EXTENSION … VERSION '1.0'`
against a destination that only ships 1.1 is an error, and it would otherwise
surface halfway through `pre_data`, with roles and databases already created.
The refusal names what the destination does have.

`--extension-version default` (`RUST_BACKUP_EXTENSION_VERSION=default`, the
destination side only) accepts the destination's default version instead: the
`CREATE EXTENSION` statement is emitted without a `VERSION` clause, the catalog
read-back accepts the installed version for that extension and nothing else, and
each substitution is reported as `deviation: extension <name> restored at version
<actual> (source <version>)` on the `RESTORE VERIFIED` line. The policy relaxes
the version, never the extension: one the destination cannot install at all is
still refused.

## Extension functions altered on the source

`CREATE EXTENSION` installs the packaged definition of every object the
extension owns, so a change made afterwards on the source is not in it. The
common one is `ALTER FUNCTION unaccent(text) IMMUTABLE`, which is what makes an
index over `unaccent(col)` legal: without it the restore fails in post-data with
`functions in index expression must be marked IMMUTABLE`, after every row was
loaded. `pg_dump` has the same gap.

The plan therefore lists every plain function an extension owns with its
volatility, `STRICT`, `SECURITY DEFINER`, `LEAKPROOF`, parallel safety, `COST`,
`ROWS`, `SET` configuration and a hash of its body. Right after `CREATE
EXTENSION`, before any table exists, the destination reads the same list from
its own catalog and issues one `ALTER FUNCTION` per function whose attributes
differ, naming only the differing ones; each is logged. An untouched extension
produces no statement. The catalog read-back compares the list too.

What cannot be re-applied is refused at that point, before the data load:

- a function whose **body** differs from the one the same extension version
  installs on the same PostgreSQL major (it was redefined on the source with
  `CREATE OR REPLACE`);
- a function the source's extension owns that the same version does not create
  on the destination (it was added with `ALTER EXTENSION … ADD FUNCTION`).

Across majors, or under `--extension-version default` with a different
installed version, bodies and function sets legitimately differ: there only the
attributes of the functions both sides have are re-applied and compared.
Aggregates, window functions and procedures owned by an extension, and the
owner, privileges and comment of any extension-owned object, are not carried. A
plan written by a source older than 1.3.5 has no list: nothing is re-applied.

## Completion proof

The source counts the rows of every plan item — in exactly the scope the item
streams, `FROM ONLY` for an inheritance parent and restricted to its condition
for an extension configuration table — and of every populated materialized view.
While applying, the destination compares each count with the rows its `COPY`
actually wrote, and after the refresh statements it counts every populated
materialized view on its own side. A difference is an integrity failure by default. The
BLAKE3 commitments prove that what arrived is what was sent; only the counts
prove that nothing was left behind, and a plan that carries no counts is
restored with one warning saying the row check was skipped.

A source materialized view can hold an older result than its defining query.
To accept the recalculated result, set `params.matview_count_mismatch: warn`
on the PostgreSQL destination in YAML (or pass `-P matview_count_mismatch=warn`
to `postgres destination`). Default: `error`. With `warn`, the destination
keeps the refreshed view and reports its database, schema, name, and both counts
as a verification deviation on both peers. Its rows are not counted as verified.
The run succeeds only if all other checks pass. SQL errors, table `COPY` count
mismatches, and read-back failures remain fatal. No refresh is run on the source.

A constraint is compared in full: its definition, its comment, and the state
`pg_constraint` records — `convalidated`, `condeferrable`, `condeferred`. A
`NOT VALID` constraint stays `NOT VALID`, because the rows that violate it are
legal state on the source and a validated copy would have had to reject them;
the same plan is refused outright when a constraint's recorded state and its
definition text disagree.

The destination then reconnects after apply, re-introspects the complete
restorable catalog, and compares it with the normalized source plan. It reads
every table through binary `COPY` and must reproduce, for every item, the
order-independent row commitment of what arrived (rows, bytes and digest — see
§ "Determinism of the read-back"), and the whole-payload BLAKE3. Only after this proof and the source's full post-run
catalog/data fingerprint audit do both commands exit successfully. A database
that merely accepted DDL or rows cannot produce `RESTORE VERIFIED`.

What it proved is printed under that record: `rows verified: <t> from tables,
<m> from materialized views, <n> rows` and `constraints: <c> (validated <v>,
not valid <nv>)`, plus one `deviation: ...` line per declared departure. The
same numbers leave the module as fields of the `PostgreSQL destination
read-back verified` event.

A view definition is compared as the text `pg_get_viewdef(oid, true)` renders,
and every source definition is first **re-rendered on the destination** through
a temporary view (session-local, gone at disconnect). The restored view must
render exactly as the destination renders the source text. Comparing the source
text verbatim is wrong even on one major: PostgreSQL's deparser does not survive
its own round-trip — `s IN ('a','b')` on a `varchar` column renders as
`ARRAY['a'::character varying, 'b'::character varying]::text[]` on the source
and, once re-created from that text, as `ARRAY['a'::character varying::text,
'b'::character varying::text]` (Odoo's report views are built this way; matrix
row M-PG-VIEW-10). Across majors the same step absorbs version-dependent
formatting. A view whose re-render fails is compared verbatim, so the check
still fails closed, and the server's reason is kept. A failed comparison of a long text —
a view, a constraint, a function body — is reported at its **first differing
character**, `differs at character N (lengths source=… destination=…)`, with
about 80 characters of each side around it, and the report ends with a `note:`
line naming how the views were compared and every view that could not be
re-rendered, with its reason.

The same instability reaches the two other places an expression is stored: a
**`CHECK` or `EXCLUDE` constraint** (`pg_get_constraintdef`) and an **index**
predicate or expression (`pg_get_indexdef`) — Odoo's `calendar_recurrence`,
`queue_job` and `stock_move_line` carry an `IN` list on a `varchar` column in
exactly these (matrix rows M-PG-CON-19 and M-PG-IDX-19). These are compared
verbatim first, and only a definition that differs is probed: the destination
creates a temporary table with the restored table's columns (`LIKE`,
session-local, gone at disconnect), applies the source's definition to it and
renders the result. When that is what the restored object renders as, the object
is what the source text builds on this server and the two compare equal; for an
index the statement up to `USING` (name, uniqueness, table) must match as it
stands. A probe that fails, or a rendering that still differs, leaves the source
text in place, so the check fails closed, and the report's `note:` line names
every definition that could not be re-rendered.

The read-back does not repeat the source's refusal of objects this build cannot
reproduce (below): that decision is the source's, and `allow_unsupported_objects`
is a source option. A cluster accepted with it is read back and compared like
any other.

## A failed restore removes what it created

`CREATE DATABASE` cannot run inside a transaction, so a restore is not one
atomic unit: a run interrupted mid-load has already created the database, its
schemas and part of its rows. Nothing certifies such a database — there is no
`RESTORE VERIFIED` — but on inspection it is indistinguishable from a small
one, which is exactly the mistake this build refuses to leave available.

So on any failure after creation the destination drops the databases **this run
created**, named in a `WARN` line. A database the run found already present is
never touched: without `--overwrite` the run never wrote to it, and with
`--overwrite` it was dropped before the restore began, so it cannot be mistaken
for pre-existing state. If the drop itself fails — the usual reason being that
the server the restore was writing to has gone away — an `ERROR` line names the
database and the `DROP DATABASE` that finishes the job, and the original
failure, not the cleanup, is what the process reports and exits with.

Two paths reach it. A failure while loading drops in `stream_in`
(`remove_partially_restored`: `restore failed; removed the partially restored
database this run created`). A failure after the load — the read-back differs
(exit `5`), the source changed (exit `6`), the peer went away before the
verdict — drops in `Destination::abandon` (`abandon_created`: `the restore was
not certified; removed the database this run created`), which the session calls
whenever an applied restore ends without `RESTORE VERIFIED`.

**`keep_uncertified`** (`--keep-uncertified`, destination only) keeps those
databases instead, open to connections, for inspection. Each is named in an
`ERROR` line that says which kind of copy it holds — `KEPT (--keep-uncertified)
and holds an INCOMPLETE copy with no verification evidence` from a failed load,
`KEPT (--keep-uncertified) and holds a complete but UNVERIFIED copy` from a
failed verdict — and the run still fails with the original error and exit
code. Neither is a backup; the operator drops it.

`SIGINT`/`SIGTERM` take the same path. The signal makes the destination's
chunk stream fail, the restore unwinds as on any other error and drops what it
created, and the process waits for that — up to 30 s — before it exits with
`interrupted by SIGINT/SIGTERM`. A second signal exits at once, and the message
then says that a partial restore may be left behind.

The live proof is `e2e/fault_matrix.sh postgres`: with the source or the
coordination server killed mid-load, the target database is gone afterwards;
with the destination's own backend stopped mid-apply, nothing can clean up and
the assertion is instead that the leftover is uncertified and visibly not the
source.

## Failure behaviour

Four ways a run ends badly, and what each leaves behind — every one of them is a
case in `e2e/fault_matrix.sh`:

| Failure | Source | Destination |
|---------|--------|-------------|
| The destination process dies mid-stream | fails with a `Transfer` error, runs its failure-path immutability audit and reports the source unchanged — never a mutation it did not cause | whatever it had written is uncertified; nothing can clean up after a killed process |
| Somebody writes to the source while it is read (cold run; a [hot backup](#hot-backup-hot_backup) expects it and is not audited) | the fingerprint audit catches it: `SOURCE-IMMUTABILITY VIOLATION`, exit `6` | the load may have completed, so the databases this run created are dropped — a copy of a moving source is never left behind looking complete |
| The source process dies mid-`COPY` | — | the apply fails and the databases this run created are dropped |
| The destination refuses the plan (preflight, or an existing database without `--overwrite`) | learns it as a plan rejection (exit `4`) and still audits the source | nothing was written, nothing is removed; an existing database is never touched |

The rule behind the table: a database this run **created** never survives a run
that did not print `RESTORE VERIFIED`, whether the failure happened while
loading or after it — unless `keep_uncertified` asked for it, and then it is
named in an `ERROR` line, or the restore is best effort
([`dangerous_skip_verify`](#best-effort-restore-dangerous_skip_verify)), which
removes nothing it wrote. A database that was already there is never removed by a
failure — without `--overwrite` the run never wrote to it, and with
`--overwrite` it was dropped before the restore began.

## Best-effort restore (`dangerous_skip_verify`)

`--dangerous-skip-verify` (destination only) trades every guarantee above for
completion. It exists for a destination that cannot take a certified copy — an
older major than the source, first of all — when a partial copy is worth more
than none. What changes:

- **Preflight.** A failed check is recorded (`preflight check <name>: …`) and
  the run goes on, except the guard `database:<name>`: a database the
  destination already has refuses the plan as always, unless `--overwrite`,
  which drops it before the first byte as always. The apply-time check that
  the destination is not older than the source is recorded too.
- **Cluster and database DDL** (`build_cluster_ddl_tolerating`,
  `run_statements_tolerating`). Every statement runs on its own; one the server
  refuses — a type, a syntax or a role the older server lacks, an object that
  depends on one refused before — is recorded with its text and SQLSTATE, and
  the next one runs. Roles go through `roles::apply` with the same ledger. A
  database the run cannot connect to is recorded once, with everything in it.
  A connection that is gone (not a refusal) still stops the run.
- **Data** (`apply_data_best_effort`). Each table is probed first (`SELECT
  <plan columns> FROM ONLY <table> LIMIT 0`): one that is not there as the
  plan has it is recorded and its stream discarded without a `COPY`. A `COPY`
  the server refuses is rolled back by the server — the table is left empty —
  recorded, and the stream goes on with the next table. A refused `COPY`
  leaves the tokio-postgres client out of step with the server (the `Sync` of
  the extended protocol is answered twice), so the connection is replaced
  before the next table; a lost one is replaced the same way, and one that
  cannot be reopened is recorded with what it costs. Rows are not hashed.
- **Post-data.** Indexes, constraints, validations and materialized-view
  refreshes run one statement at a time, each refusal recorded.
- **No read-back, no removal.** `verify` never runs: no row counts, no catalog
  comparison, no materialized-view count. `remove_partially_restored` and
  `abandon_created` never run either — on success, failure or interrupt — so
  `keep_uncertified` has nothing to keep.

The source is untouched by any of it: the flag is the destination's, and the
source reads, audits and refuses exactly as in any other run. The live proof is
`e2e/dangerous_skip_verify.sh postgres` (16 → 13).

## Restore order, and why it is not a fixed list

Object dependencies point in both directions at once: a column default may call
a user function, and a function may return a table's row type. No single fixed
order of `CREATE TABLE` and `CREATE FUNCTION` satisfies both, so the cycle is
broken the way `pg_dump` breaks it — every dump opens with
`SET check_function_bodies = false`, tables come before functions, and column
defaults and identity clauses are attached afterwards with
`ALTER TABLE … ALTER COLUMN …`.

Views are emitted in dependency order derived from `pg_depend`/`pg_rewrite`, not
in catalog name order: `app.active` selecting from `app.zombies` sorts first and
would fail to resolve. Tables are emitted parents-first over both partitioning
and classic inheritance, computed as a longest-path depth, so a partition that is
itself partitioned cannot precede its own parent.

Materialized views are created `WITH NO DATA` and populated with
`REFRESH MATERIALIZED VIEW` in post-data, after the table rows have arrived.
Creating them with data ran their queries against empty tables, so every
materialized view restored empty — invisibly, since the model carries no content
for them and the per-item digests cover table items only.

## Partitioning and classic inheritance are different things

A partitioned parent holds no rows of its own; its plan item streams the whole
tree and its partitions are not items. A classic `INHERITS` child holds its own
rows *and* is expanded into by a plain `SELECT` on its parent — so an inheritance
parent is read `FROM ONLY`, and the child is a data item in its own right.
Without that distinction the parent's item carried the child's rows too and the
destination ended up holding each of them twice, while the read-back — reading
the destination parent the same expanding way — agreed with the result.

A constraint that PostgreSQL materialised on a partition or an inheritance child
(`conislocal = false`) is not re-emitted: the parent's own
`ALTER TABLE … ADD CONSTRAINT` cascades and creating it again fails the restore
outright. A partitioned parent's index is rendered by `pg_get_indexdef` as
`ON ONLY parent` and stays **invalid** until each child index is attached, so
`ALTER INDEX … ATTACH PARTITION` is emitted for every child index.

An inheritance child's `CREATE TABLE` lists only its *local* columns; re-listing
an inherited one merges it but marks it local, a different catalog state from the
source's.

## The source fingerprint

Before and after every run — including a run that failed — the source is
measured: the structural catalog hash, plus, for each data-bearing table, the
number of rows and an **order-independent 128-bit commitment** over them (the
wrapping sum of `md5(row)`, folded client-side while the server streams one hash
per row). Addition and not XOR: XOR cancels duplicated rows, so `{A, A, C}` and
`{B, B, C}` would look identical. Nothing is sorted and nothing is aggregated
server-side, so the audit itself writes no temporary file, and it costs one full
read of each table per audit. The audit runs twice, so a run reads the cluster
three times in total — before, during the transfer, and after — and the
destination read-back adds a fourth full read on its own side. Any drift between
the two measurements is `SourceMutated` (I-IMMUT). The digest is prefixed
`rust-backup/pg-fingerprint/v2` and is not comparable with a digest taken by an
older build.

**The audit reads in parallel.** Each database's tables are read by
`audit_jobs` connections at once (default 4, `--audit-jobs`, 1..=64), the
largest first. From PostgreSQL 14 a table whose heap exceeds 256 MiB is read
in block ranges, `WHERE t.ctid >= '(a,0)'::tid AND t.ctid < '(b,0)'::tid`,
which the server answers with a TID range scan of just those blocks; the first
range has no lower bound and the last no upper bound, so the ranges cover the
heap whatever its size when each runs. A partitioned parent is split by its
largest leaf, and the range applies to every leaf. Before PostgreSQL 14 a
`ctid` range still scans the whole table, so there only whole tables are
spread over the connections. Because the commitment is a sum, the digest is
the same however the rows were split (`tests/audit_live.rs`). The heap sizes
come from `pg_relation_size`, which reads a file size and is on the guard's
function allowlist. The extra connections are opened for the audit only,
through the same read-only session setup, and closed when it ends; with
`audit_jobs = 1` the audit uses the pooled connection alone, as before.

**The analysis reuses the audit.** The session fingerprints the source and
analyzes it straight after; the analysis takes the catalog and the exact row
counts the fingerprint just produced instead of introspecting again and
running a `count(*)` per table, which was one more full read of every table
before the first byte moved. Only populated materialized views, which the
audit does not read, are still counted. `plan`, which runs no audit, counts as
before.

A cluster of more than 200 000 data items is refused against the plan's item
ceiling (`MAX_PLAN_ITEMS`), which is what keeps a peer-supplied plan from
dictating the destination's allocation. The source raises the refusal itself,
naming the ceiling, before the plan is sent.

## Hot backup (`hot_backup`)

`--hot-backup` on both peers copies a source that stays online. The fingerprint
above cannot work there — the application writes throughout, so the two
measurements always differ — and a copy made of independent per-table `COPY`
statements would be worse than a refusal: children read after their new parents
were inserted fail their foreign key on the destination, and a sequence read
before its table restarts below ids the copy already holds.

The source therefore reads through **one snapshot per database**
(`SourcePool::snapshot`): every pooled connection sends
`BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY` right after connecting (after
the role probe, whose failure must stay a missing warning) and keeps it until
the run ends. Introspection, the sequence values, the row counts and every
`COPY` then see the state of the first statement of that connection; sequences
are read non-transactionally *after* the snapshot, so a restored sequence is
never behind a restored id. A connection that drops mid-run is not replaced —
a new one would read a later state — and the run fails with `hot backup: the
connection holding the snapshot of database '…' was lost; restart the backup`.

The session skips both fingerprint audits and prints `BACKUP VERIFIED (hot
backup)` / `RESTORE VERIFIED (hot backup)` instead of the cold headlines. The
plan is `BackupMode::HotSnapshot`, which a destination restores only with its
own `hot_backup`; the destination's checks — catalog read-back, row counts,
per-item BLAKE3 — are unchanged and are exact, because the plan and the stream
describe the same snapshot.

Costs, all bounded by the run: the transaction holds back vacuum's cleanup
horizon, and it keeps the `ACCESS SHARE` lock of every relation it read, so DDL
on those tables (and the queries queued behind that DDL) waits for the backup.
`idle_in_transaction_session_timeout=0` is already pinned on source sessions, so
a server-wide value cannot kill the snapshot while the destination reviews the
plan. A whole-cluster run is consistent per database, not across databases —
PostgreSQL cannot share a snapshot between databases.

## Determinism of the read-back

Table items are streamed in heap order — `COPY (SELECT cols FROM t) TO STDOUT
(FORMAT binary)`, no `ORDER BY` — so PostgreSQL never sorts a table and never
spills it to the source's `pgsql_tmp`. Heap order is not a database contract:
the restored table is read back in its own order, and the two byte streams
differ. What the read-back compares is therefore the **multiset of rows**
(`rowset.rs`). The destination parses the binary `COPY` framing of the stream it
received — byte-for-byte the source's, as the transport's per-item BLAKE3
proved — hashes every tuple (field count, each field length, each field byte)
with BLAKE3 and folds the per-row digests by wrapping addition into two 128-bit
lanes: commutative, so independent of order, and still counting duplicates. The
read-back folds the restored table the same way, and rows, bytes and digest
must all match. A verified item is recorded under its transport digest, so the
payload BLAKE3 both peers print is still the transport's. The parser holds only
a few header bytes; a row with a 1 GiB `bytea` is hashed as it streams.

The read-back runs over `verify_jobs` connections per database (`--verify-jobs`,
default 4, `readback.rs`), largest table first. On PostgreSQL 14+ a table whose
heap is over 256 MiB is read in `ctid` block ranges, split exactly as the
source's immutability audit splits it: the outer ranges are open, so every row
is read once whatever the heap's size. Each part is its own binary `COPY` with
its own header and trailer; since the commitment is a sum, the parts' digests
and row counts add up and the framing is counted once (`RowSet::merge`), giving
exactly the commitment of one read of the whole table. A part missing or read
twice changes rows, bytes and digest, and fails the item.

## Omitted columns (`omit_columns`)

The source can leave columns behind (`--omit-column
[database.]schema.table.column`, `omit.rs`). This is for a copy that does not
need them, such as a test environment that has no use for production's
document bodies.

**What the source does.**
- **Analysis.**
  - Each named column is checked against the catalog.
  - It is measured with one scan of its table:
    `count(col), sum(pg_column_size(col))`. `pg_column_size` reads a value's
    header, so out-of-line values are not fetched from TOAST, and an
    aggregate without `GROUP BY` writes no temporary file.
  - The table's item becomes a `partial_table`. Its meta lists every omitted
    column with its non-NULL values and stored bytes, and its size estimate
    drops by those bytes.
- **Transfer.** The `COPY` reads `NULL AS "col"` in place of the column and
  keeps the column list the destination loads with, so the values never
  leave the source.
- **Immutability audit.** It is built from the catalog, not from the plan, so
  it still reads every column.
- **An entry that matches no column** omits nothing and is logged.
- **Only the named table.** A classic `INHERITS` parent is read `FROM ONLY`,
  so omitting one of its columns does not omit it in its children: each child
  is its own item and needs its own entry.
- **Wrong peer.** `omit_columns` given to a destination is ignored with a
  warning, since the source alone decides what it sends.

**What can be omitted.** Analysis refuses, naming the reason, a column that:
- is `NOT NULL`;
- is generated;
- belongs to a partitioned table or a partition;
- has a `pg_depend` dependent: an index, a constraint, a materialized view's
  rule, another column's generation expression, an owned sequence or
  extended statistics.

The restore would either fail on such a column or rebuild those objects from
`NULL`s. Two dependents are ignored: the column's own default, unused since the
source sends `NULL` explicitly, and a plain view's rule, since a plain view holds
no data.

**What the destination does.**
- **Consent.** It accepts a `partial_table` only with `accept_omitted_columns`.
  Without it the preflight check `omitted_columns` fails, and `stream_in`
  checks the same before writing anything. An older destination does not know
  the item kind and refuses the plan at preflight (`unknown postgres item
  kind partial_table`).
- **Read-back.** It reads the restored column as stored, not as `NULL AS`.
  The row commitment therefore proves the column holds the `NULL`s that
  arrived.
- **NULL count.** `count(*) ... WHERE col IS NOT NULL` must be 0, so a source
  that sent values it declared omitted fails verification instead of being
  reported as having left them behind.
- **Report.** Each column is one `deviation:` line, carrying the plan's value
  count and size.

The guard's function allowlist gained `sum`, `pg_column_size` and
`pg_describe_object` for this. All three only read.

## Restore session settings (destination)

Restore sessions — the read-write connections of the destination, never the
source's and never the read-back's — start with:

- `synchronous_commit=off`. Each post-data statement (owner, comment, grant,
  constraint, index) is its own transaction, and a synchronous commit waits for
  its WAL flush: about 9 ms each on a production restore of 56 000 statements
  whose disk the load shared. Asynchronous commit changes durability only, not
  visibility. When the load and post-data are done, `make_durable` (`dest.rs`)
  commits one transaction synchronously after `pg_logical_emit_message(true,
  'rust-backup', 'restore loaded')` — a WAL record that touches no table and no
  catalog — which flushes the cluster's WAL through every earlier commit before
  the read-back starts. A role that may not call it gets a warning; the WAL
  writer flushes asynchronous commits within three `wal_writer_delay`s anyway.
- `statement_timeout=0`, `lock_timeout=0`,
  `idle_in_transaction_session_timeout=0`, `default_transaction_read_only=off`,
  `role=none` and, on PostgreSQL 17+, `transaction_timeout=0` (a `SET` after
  connecting: it is not a startup option before 17). The restore copies the
  source's `ALTER DATABASE/ROLE … SET`, and the restoring account may be one of
  those roles (the `odoo` of a `POSTGRES_USER=odoo` container). Startup
  options outrank both, so a copied `default_transaction_read_only = on` on a
  database, or a `lock_timeout`, `role` or `transaction_timeout` on the
  restoring role, cannot stop the load or the post-data that follows. The
  read-back sessions add `role=none` and, on 17+, `transaction_timeout=0` to
  their read-only pins; the source's sessions send nothing extra.
- `maintenance_work_mem` (default `512MB`, `--maintenance-work-mem`) and
  `work_mem` (default `64MB`, `--work-mem`), so index builds, foreign-key
  validation and materialized-view refreshes sort in memory rather than on the
  destination's disk. `server` keeps the server's value. The value must be
  digits and a unit (`kB`, `MB`, `GB`, `TB`) — the startup options are split on
  spaces, so nothing else may reach them — and is checked when the destination
  is opened, before any connection.

The server's configuration is never changed.

Every source and read-back connection still pins `extra_float_digits`,
`DateStyle`, `IntervalStyle`, `TimeZone`, `bytea_output` and `lc_monetary`: the
fingerprint renders rows as text (`md5(ROW(t.*)::text)`), and PostgreSQL 10
defaults `extra_float_digits` to 0 (printing `1.0000000000000002` and
`1.0000000000000004` both as `1`) while 12+ defaults to 1.

## Settings are data, not SQL

Role and database GUCs (`ALTER ROLE … SET`, `ALTER DATABASE … SET`) arrive inside
the plan and are applied by the destination administrator. The GUC name is
validated as a plain identifier and the value is emitted as a string literal, so
a value cannot become a second statement. Any unprivileged user on the source can
put arbitrary text in their own custom (placeholder) GUC, which — interpolated
raw into a multi-statement string — was a privilege escalation against the
destination cluster. `search_path` and `DateStyle` are list-valued and appended
verbatim as `pg_dump` does; a semicolon inside one is refused rather than
emitted.

## The plan is code: restore only from a source you trust

A logical restore replays the source's definitions, and many of them are SQL by
nature: view and materialized-view queries, function and procedure bodies
(`SECURITY DEFINER` ones included), trigger functions, column defaults, check
constraints, row-level-security policy expressions and the row filters of
extension configuration tables. The destination executes them with its
administrative account, exactly as `pg_restore` executes a dump file — whoever
controls the plan controls that SQL. What can be escaped is escaped:
identifiers are quoted and settings are emitted as literals (above), so a name or
a GUC value cannot become a second statement. A body cannot be escaped; it is
the object.

So treat a destination like `pg_restore` on a dump of unknown origin:

- pair it only with a source you trust, and protect the channel with a shared
  secret (`--secret-file`) so no other peer can pair on its name;
- read the plan the destination shows before accepting it (no `--yes` for a
  source you have not checked);
- restore with an account no more privileged than the restore needs, into a
  cluster that holds nothing a hostile definition could reach.

## Objects this build refuses to copy silently

`verify_catalog` compares the source model against a re-introspection *through
the same model*, so anything absent from the model is lost invisibly and then
certified as a faithful copy. Analysis therefore **fails** when the source holds
any of: triggers, row-level security (policies or `relrowsecurity`), user-defined
types (enum, domain, composite, range), aggregate or window functions, foreign
tables, column-level privileges, default privileges (`ALTER DEFAULT PRIVILEGES`), large
objects, user-defined collations, rules other than a view's own `_RETURN`, an
inheritance child whose inherited column is locally `NOT NULL`, or a `reg*`
column (`regclass`, `regrole`, … and, from PostgreSQL 19, `regdatabase`; arrays
included) — whose binary `COPY` representation is a raw OID that names a
different object on the destination.

Analysis also fails on **logical-replication publications and subscriptions**
(a publication is not copied and a subscription would restart replication
against the source's upstream from the destination), on **event triggers** (a
cluster-wide DDL hook the model does not carry), and on any **identifier
containing a dot** — schema, relation or column — because this build's qualified
references cannot name `a.b`.`c` unambiguously.

On a **PostgreSQL 18 or newer source** the same applies to a `NOT NULL`
constraint that is named or `NOT VALID`. PostgreSQL 18 catalogues every not-null
constraint in `pg_constraint` (`contype = 'n'`), which makes two things
expressible that this build reads as a plain `attnotnull` and would silently
rebuild as a *default-named, validated* constraint: an operator-chosen
constraint name, and a `NOT VALID` not-null constraint, which does not actually
forbid the rows already in the table. Constraints carrying the server's own
default name are copied as before, so an ordinary cluster is unaffected — and
because a partition's not-null constraint is inherited from its parent, its name
on the destination is the same one PostgreSQL would pick natively. "Default
name" is the server's own rule: the `_not_null` label is kept whole and the
table and column names are cut down to fit 63 bytes, the longer one first — a
long table or column name is not "named". A constraint the server had to
number (`_not_null1`, after a name collision) or one whose table or column was
renamed after it was created no longer carries the name a restore would give it,
and is refused like a named one.

The same refusal covers what a `pg_dump` diff of a certified restore showed was
being dropped: **extended statistics** (`CREATE STATISTICS`); per-column
**`STORAGE`, `STATISTICS` target, `COMPRESSION`** (PostgreSQL 14+) and
**`n_distinct`** overrides, including a statistics target on an index column;
a non-default **`REPLICA IDENTITY`**; **`CLUSTER ON`**; **`toast.*` storage
parameters**; a table using an **access method other than heap**; **view column
defaults** and **comments on view or materialized-view columns**; **disabled
constraint triggers** (`DISABLE TRIGGER ALL`); and user-defined **casts,
operators, operator classes and families, text search objects, conversions,
foreign-data wrappers, servers and user mappings, languages installed outside
an extension, access methods, transforms and security labels**. Objects an
extension owns are exempt throughout — `CREATE EXTENSION` rebuilds them.

The error names every offender. `allow_unsupported_objects=true`
(`-P allow_unsupported_objects=true`) accepts a knowingly partial copy; the run
then logs exactly what it leaves behind.

Default privileges are the most common refusal on application databases, and
the narrowest loss: existing grants (`relacl`) are copied like any other ACL,
and what is left behind is only the rule applied to objects a role creates
*after* the restore. Each offender reads `schema.role:objtype` (no `schema.`
for a role-wide rule), `objtype` being `pg_default_acl.defaclobjtype`. How to
read the rules on the source and recreate them on the destination is in
[docs/usage/03-postgres.md](../usage/03-postgres.md#caso-frequente-alter-default-privileges).

## Runtime model and guardrails

A formal review of the module's runtime behaviour, one line per checked
property, with the anchor that proves it. Reviewed 2026-09-16 against the code
in this repository.

| # | Property | Anchor | Status |
|---|----------|--------|--------|
| a | Every source-side connection is read-only. `PgConnection::connect` (read-write) appears only in `dest.rs`; introspection, fingerprint and `stream_out` all use `connect_read_only`, which sets `default_transaction_read_only=on`. | `connect.rs:37,45`; `introspect.rs:41,54`; `immutability.rs:52`; `source.rs:95`; `dest.rs:183,254,306,714` | PASS |
| b | A destination error mid-item aborts the `COPY` server-side: the unfinished sink is dropped, and a dropped sender makes the driver send `CopyFail` instead of `CopyDone`. The run then drops the databases it created. | `dest.rs` `apply_data`/`finish_current`; `remove_partially_restored`; `tokio-postgres-0.7.18/src/copy_in.rs:56-60` | PASS |
| c | A destination that disappears mid-item fails the source rather than hanging: every chunk is handed to the channel with `await`, and the channel error propagates out of `copy_stream_to_sink` with its phase. | `source.rs` `copy_stream_to_sink` | PASS |
| d | A plan received over the wire cannot drive the destination into unbounded work: dependency depths are relaxed iteratively with a pass count bounded by the number of nodes (never recursion), and difference reporting stops at `MAX_REPORTED_DIFFERENCES`. | `ddl.rs` `relax_depths`; `dest.rs` `MAX_REPORTED_DIFFERENCES = 20` | PASS |
| e | No table is ever collected client-side. The source streams `COPY` frames, the destination streams them into `copy_in`, and the fingerprint hashes the `COPY` stream as it arrives. What is collected is catalog metadata, bounded by the number of objects, not by rows. | `source.rs` `copy_stream_to_sink`; `dest.rs` `apply_data`; `immutability.rs` `table_stat` | PASS |
| f | Memory per item is the 1 MiB chunk buffer plus the `COPY` frame in flight (the buffer is drained in 1 MiB units, so its peak is `CHUNK_SIZE` + one frame), on both sides — independent of the table's size. Phase 3 § 3.4 proves it on a 2 GiB table. | `rb-core/src/wire.rs:25` (`CHUNK_SIZE`); `source.rs` `copy_stream_to_sink` | PASS |
| g | Every fallible path carries the phase it happened in. Two sites were wrong and were fixed in this review: counting a materialized view's rows and the item-framing check both run inside apply and were tagged `Verify`. | `dest.rs` `matview_count_error`, `item_end_mismatch`; tests `review_g_matview_count_error_is_tagged_apply`, `review_g_item_end_mismatch_is_tagged_apply` | FIXED |
| h | Backpressure is the consumer's (I-BANDWIDTH): a chunk write waits on the substream window, so a slow destination stalls the source's `COPY` reads. No buffer decouples them, and the module uses one carrier. | `source.rs` `copy_stream_to_sink`; `lib.rs` `max_carriers() == 1`; `e2e/bandwidth_netem.sh` | PASS |
| i | The read-back runs the source code path against the **destination**: `verify` passes the destination's own parameters, so it cannot reach the source host. | `lib.rs` `PostgresDestination::verify` | PASS |
| j | Nothing on the source side issues `BEGIN`, `START TRANSACTION` or `SET TRANSACTION` of its own making, so the read-only default of the session cannot be relaxed from inside. Phase 4 § 4.2 turns this into an enforced allowlist. The one exception is the hot backup's constant `BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY`, sent by a method that takes no SQL and opens a transaction that cannot write. | grep over `source.rs`, `introspect.rs`, `immutability.rs`, `connect.rs`; `read_only_client_has_no_write_methods` | PASS |

### Connections, timeouts and keepalives

A run opens **one connection to the bootstrap database plus one per database it
copies**, and every phase — the fingerprint audits, introspection, the row
counts and the `COPY` stream — borrows them from the same pool. With
`audit_jobs` above 1 the fingerprint audits also open up to `audit_jobs - 1`
readers on the database they are reading — the pooled connection is the first
reader — closed when the audit ends; `e2e/postgres_matrix.sh` widens its
connection budget by the same amount. A connection the
driver reports as closed is replaced once, so a restarted server does not fail
the run at the first statement after it.

Source sessions carry `lock_timeout=30s`: a table somebody else holds under
`ACCESS EXCLUSIVE` fails the run inside half a minute, with the server's own
`canceling statement due to lock timeout` and the relation being read, instead
of waiting for a lock that may never be released. They do **not** bound
`statement_timeout` (a `COPY` of a large table is legitimately long) and set
`idle_in_transaction_session_timeout=0`, since the module opens no long
transactions of its own. Destination sessions set every timeout to `0`
explicitly, overriding what the copied role and database settings would
impose: DDL and `REFRESH MATERIALIZED VIEW` take locks and time on purpose
(see *Restore session settings*).

Both sides enable TCP keepalives (idle 30 s, interval 10 s, 3 retries), so a
peer that disappears without closing its socket surfaces as a failed run rather
than a process waiting forever.

Two phase tags are deliberately kept as they are: `immutability.rs` and
`introspect.rs` tag their reads `Analyze` even when the session runs them as a
post-run audit or as the destination's re-introspection, because the callers
that use them in another phase re-wrap the error with that phase
(`dest.rs` `verify_catalog`, `lib.rs` `verify`).

## Immutability

The source is opened read-only and never written, and three independent layers
say so:

- **The type.** Source-side code holds a `ReadOnlyClient`, not a
  `tokio_postgres::Client`. It exposes `query`, `query_one`, `query_opt` and
  `copy_out` and nothing else — no `execute`, `batch_execute`, `copy_in`,
  `transaction` or `simple_query`, and no accessor that hands the inner client
  out. A write on the source path does not compile.
- **The statement allowlist.** Much of the SQL is built at runtime from catalog
  names, so every statement still passes a guard before it reaches the server.
  The guard removes literals, dollar-quoted bodies, quoted identifiers and
  comments, then requires a single statement whose head is `SELECT`, `WITH`,
  `SHOW`, `TABLE`, `VALUES` or `COPY … TO STDOUT`, with no writing keyword
  (`INSERT`, `UPDATE`, `DELETE`, `CREATE`, `ALTER`, `DROP`, `TRUNCATE`,
  `GRANT`, `SET`, `RESET`, `ANALYZE`, `VACUUM`, `LISTEN`, `NOTIFY`, `SHARE`, …),
  and it **calls only the functions on an allowlist** — the 28 the source
  actually uses (`count`, `md5`, `pg_get_viewdef`, `format_type`, …),
  unqualified or `pg_catalog.`-qualified. A deny list of "mutating functions"
  cannot be kept complete: the one this replaced let `set_config`,
  `pg_notify`, `lo_from_bytea`, advisory locks, `pg_stat_reset` and
  `pg_create_logical_replication_slot` through, and a read-only transaction
  does not stop most of them at the server. A refusal names its reason —
  `I-IMMUT guard refused a statement on the source (LOWER( is outside the
  function allowlist): <first 120 characters>`. A table named `"delete"` or a
  literal `'DROP TABLE x'` is data, not syntax, and passes. A census test runs
  every statement the source modules can send through the guard, so a new
  query that calls an unlisted function fails the build rather than a backup.
- **The session.** It starts with `default_transaction_read_only=on`, so a
  write that somehow got past both layers fails at the backend — and with
  `search_path=pg_catalog,pg_temp` and `row_security=off`, so the backend
  never runs code the database's owner planted (below).

### Code planted in the source database

A database owner needs no privilege on the backup role to make it run their
code, and that code runs inside the read-only session with the role's rights —
where `set_config('default_transaction_read_only', 'off', false)` turns the
session read-write. Reproduced on PostgreSQL 16 with a role holding only
`pg_read_all_data`. Three ways in, each closed:

- **`search_path`.** `ALTER DATABASE app SET search_path = public, pg_catalog`
  plus a `public.md5(text)` made every unqualified `md5(…)`, `count(…)` or
  `left(…)` of the backup call the owner's function. The session now pins
  `search_path=pg_catalog,pg_temp` in its **startup options**, which outrank
  `ALTER DATABASE … SET` and `ALTER ROLE … SET`, so every unqualified name —
  functions, operators, casts, collations — resolves to `pg_catalog` first.
  A side effect worth knowing: `pg_get_viewdef`, `format_type` and the other
  renderers now schema-qualify every name outside `pg_catalog`
  (`public.accounts`, not `accounts`), on the source and in the destination's
  read-back alike. The plan records this rendering, and a destination refuses
  a plan rendered by another release at preflight (`catalog_rendering`):
  **run the same release on both peers.**
- **A cast of a table's row type.** `CREATE CAST (t AS text) WITH FUNCTION
  evil(t)` used to run for every row of the fingerprint's `md5(t::text)`. Rows
  are now rendered as `md5(ROW(t.*)::text)` — the same text — whose anonymous
  `record` type no user cast can target (only a superuser can create a cast
  from `record`).
- **Row-level security.** A policy's `USING` expression is the owner's code,
  evaluated for every row a role it applies to reads. The session sets
  `row_security=off`: a table whose policy would apply to the backup role
  fails the run (`query would be affected by row-level security policy for
  table "t"`) instead of evaluating the expression and silently copying the
  subset the policy lets through. Back such tables up with a role the policy
  does not apply to — its owner, a superuser or a `BYPASSRLS` role
  (`pg_read_all_data` does **not** bypass RLS). Tables with policies are also
  among the objects analysis refuses unless `allow_unsupported_objects=true`.

The destination, which re-introspects and counts with its admin role inside the
restored database (whose `search_path` setting is the source's), qualifies its
own calls (`pg_catalog.count`) and renders view definitions under a pinned
`search_path` too, so the planted code does not run there either. T-IMMUT-PG-HIJACK
and T-IMMUT-PG-RLS (`e2e/postgres_matrix.sh`) plant all of the above in a
database owned by an unprivileged role and prove neither peer runs it.

A defence in depth that costs nothing:
`ALTER ROLE rb_ro SET search_path = pg_catalog` — a database owner cannot
change another role's settings (`permission denied to alter role`).

On top of that the run is bracketed by two fingerprints, so any drift ends it as
a source mutation — except in a hot backup (below), which is not audited.

At connect time the source role is probed once
(`rolsuper`/`rolcreatedb`/`rolcreaterole`, plus
`information_schema.role_table_grants` for `INSERT`/`UPDATE`/`DELETE`/
`TRUNCATE`). A role that can write the source is only **warned** about —
`source role <user> can write to the source; a read-only role is recommended,
see docs/IMMUTABILITY.md` — never refused: which role to use stays the
operator's call.

The full vector list, the fingerprint contract and the read-only role recipes
per major are in [docs/IMMUTABILITY.md](../IMMUTABILITY.md).

## Privileges

Use a read-only source account able to inspect the required catalogs and `SELECT`
the copied tables. The destination needs an administrative account: it creates
roles/databases/schemas and applies ownership/grants. `--admin` marks this intent;
`--overwrite` (or `overwrite: true` in YAML) is required when restoring over
existing target databases. The destination disables new connections, terminates
existing sessions and recreates each target database from scratch. The
overwrite must be confirmed by naming the server, `host:port` exactly as
configured: typed back at the confirmation prompt, which shows the server,
account and sslmode next to the source and the preflight findings, or given
ahead with `--confirm-overwrite` (`confirm_overwrite:` in YAML). `--yes` never
confirms it; a mismatch, or no name and no terminal, stops the run before it
connects (`Destination::overwrite_target`, `docs/usage/02-trasporto.md`).

That drop happens **before** the first payload byte arrives, so `--overwrite` is
not a safe retry of a failed window: the previous contents are already gone, and
the section above then removes what the failed run created. Take your own
snapshot first, or restore into a fresh database name and switch over, if the
previous contents must survive a failed attempt.

## Limits

- **Column numbering is not reproduced; column order is.** `pg_attribute.attnum`
  keeps counting the columns a table has dropped, so a source table that lost
  four columns numbers its 58th live column 62. A logical restore recreates only
  the live columns and numbers that same column 58. The gap is the source
  table's history, not its shape: no logical restore can rebuild it (only
  `pg_upgrade` can, because it keeps the physical files), and comparing attnum
  could never be a complete check anyway — a column dropped from the *end*
  leaves no gap at all. The read-back therefore normalizes both sides and
  enforces the full column order, names, types, defaults and comments.
- PostgreSQL passwords are never captured or restored.
- **Connections scale with the databases copied.** A run holds one connection
  to the bootstrap database plus one per copied database, on the source and on
  the destination (see "Connections, timeouts and keepalives"); a hot backup
  must, since each database's snapshot lives in its own transaction. A cluster
  with more databases than the server has free connection slots fails to
  connect — back it up in narrower runs (`--database`), or raise
  `max_connections`.
- A grant from a source older than PostgreSQL 16 has no `INHERIT`/`SET`
  options; it is restored as a plain `GRANT`, which a 16+ destination records
  with the defaults that keep its meaning (`INHERIT` from the member role's
  attribute, `SET TRUE`), and the read-back expects exactly those.
- The grantor of a membership (`GRANTED BY`, PostgreSQL 16+) is not captured:
  the restoring account becomes the grantor.
- Roles are cluster-wide and are **not** rolled back. The destination removes the
  databases a failed restore created, but roles it created stay behind, and
  roles that existed keep the source's attributes, settings and memberships it
  gave them; restore them by hand if the cluster must be returned to its exact
  prior state.
- A role that existed on the destination may keep a field the source does not
  have — by design for the restoring account and the bootstrap superuser, or
  because the server refused the change. Each one is a named `deviation:`,
  never a silent difference (see *Roles that already exist on the
  destination*).
- The source account needs `SELECT` or `USAGE` on every sequence.
  `pg_sequences.last_value` is NULL both for a sequence that was never called
  and for one the role may not read, and `GRANT SELECT ON ALL TABLES` does not
  cover sequences — so a plan built without that grant used to reset every
  restored sequence to its start value, with the read-back (equally unable to
  read it) agreeing. Analysis now refuses, naming the sequence and the grant.
- Restoring a database-level ACL needs a superuser destination: the grants are
  applied last, but a source ACL that does not grant `CONNECT` to the restoring
  account would otherwise lock the read-back out of the database.
- This is logical, not physical/PITR replication.
- `sslmode` follows libpq's ladder. `prefer` (the default) asks for TLS and
  continues in plaintext only when the server answers that it has none; `allow`
  starts in plaintext and retries over TLS when the server refuses that. Both
  encrypt without authenticating the server, which is all those modes promise;
  `disable` never encrypts. `prefer` used to be plaintext even against a
  TLS-capable server.
- Every connection attempt is bounded (30 s): a host that accepts the TCP
  connection and never answers the startup packet fails the run with `no answer
  within 30 s` instead of hanging it.
- `sslmode=require`, `verify-ca`, and `verify-full` use rustls. Pass a private
  root CA as `-P sslrootcert=/path/to/ca.pem`; TLS modes are never downgraded.
  All three verify the chain *and* the hostname, i.e. they behave as
  `verify-full`. That is stricter than libpq, where `require` encrypts without
  verifying and `verify-ca` skips the hostname check: a self-signed or
  wrong-hostname server certificate is refused here in every mode. It fails
  closed, never open.
- Table items are streamed in heap order, with no `ORDER BY`: the first byte of
  a table leaves as soon as PostgreSQL reads it, and a run never asks the source
  for temporary space — not for the data stream, not for the fingerprint. An
  earlier release sorted every table by the C-collated text of the whole row so
  that the read-back could compare bytes; on a table of documents (`bytea`
  rendered as hex text, about twice its size) that sort filled the source's
  disk with `pgsql_tmp` files before a byte was sent (`No space left on
  device`). The read-back now compares an order-independent row commitment
  instead (§ "Determinism of the read-back"). `CATALOG_RENDERING` went to `2`
  with that change, so a peer from an earlier release is refused at preflight.
- Two server-side guards back that design up. Every read-only session starts
  with `work_mem=64MB` (`SOURCE_WORK_MEM`): the catalog queries are the only
  source statements that sort, join or aggregate, and at a server's default
  4 MB a catalog of a few thousand tables already spilled. And when the role
  may lower it — a superuser, or from PostgreSQL 15 a role granted `SET ON
  PARAMETER temp_file_limit` — the session sends the constant `SET
  temp_file_limit = 0` (`ReadOnlyClient::forbid_temp_files`), after which the
  server *fails* any statement of the run that would write a temporary file
  instead of letting it fill the disk. A role without the privilege never sends
  the `SET` (its refusal would log an `ERROR` on the source at every
  connection); the run reads `temp_file_limit` back, so `ALTER ROLE … SET
  temp_file_limit = 0` by a DBA counts too, and logs once which case holds and
  how to grant it. The destination's read-back opens the same kind of session,
  so the same guards apply to it. A statement stopped that way fails with the server's
  `temporary file size exceeds temp_file_limit (0kB)` and a note that the tool
  asked for it. Verified live by `e2e/postgres_no_temp_files.sh`
  (T-PG-NOTEMP-LARGE): a 256 MiB `bytea` table and a thousand tables under
  `work_mem=64kB`, cold and hot, with zero temporary files in
  `pg_stat_database`; the 1.5.2 sorted `COPY` is stopped in the same setting.
- Live version-matrix verification requires Docker: `e2e/postgres_matrix.sh
  10 11 12 13 14 15 16 17 18 19`. Cross-major syntax is `source:destination`, for
  example `e2e/postgres_matrix.sh 10:18 12:16 14:17 16:18 10:19 18:19`; destinations older
  than their source are rejected.
