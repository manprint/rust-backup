# Source immutability (I-IMMUT)

The first invariant of this tool: **a backup never alters its source.** Every
run measures the source before it starts and again when it ends — including a
run that failed, was aborted, or died mid-stream — and a difference between the
two measurements ends the run as `SOURCE-IMMUTABILITY VIOLATION` (exit `6`)
instead of certifying the copy. The source side of every module is opened
read-only, and what it may ask the backend for is an allowlist, not a
convention.

"Altered" means anything a user could observe as state: rows and documents and
objects, schema and catalog, ownership and privileges, and the metadata that
belongs to the data (an object's tags, a file's mode or modification time).

Two things are deliberately **not** counted as alteration, because no reader can
avoid them:

- **Server statistics counters.** Reading a table moves
  `pg_stat_user_tables.seq_scan`, a MongoDB read moves `serverStatus` counters,
  an S3 `GetObject` appears in access logs. The fingerprint normalizes planner
  estimates away for exactly this reason.
- **Server log volume.** A run leaves lines in the source's log. The e2e suite
  reads those lines as evidence that nothing else happened.

Everything else in this document is either guarded by construction or listed as
a vector with the test that proves it closed.

## Vectors per module

`Reachable by our code?` answers one question only: whether the source side of
this repository can reach the vector at all. `no (by type)` means the source
holds a wrapper that does not expose the call; `no (by guard)` means the call
exists but a run-time allowlist refuses it; `accepted` means it happens and is
documented as harmless.

### PostgreSQL

| Vector | Reachable by our code? | Guard | Evidence |
|--------|------------------------|-------|----------|
| Any write method of the driver (`execute`, `batch_execute`, `copy_in`, `transaction`, `simple_query`) | no (by type) | the source side holds `ReadOnlyClient`, which exposes only `query`, `query_one`, `query_opt` and `copy_out` and hands the inner `tokio_postgres::Client` to nobody | `read_only_client_has_no_write_methods`, T-IMMUT-LINT |
| `INSERT` / `UPDATE` / `DELETE` / `MERGE` / `TRUNCATE` | no (by guard) | statements are built from catalog names, so each one passes `guard_read_only` first: the head must be `SELECT` / `WITH` / `SHOW` / `TABLE` / `VALUES` / `COPY … TO STDOUT` and no writing keyword may appear outside a literal. The session also carries `default_transaction_read_only=on` | `guard_rejects_each_denied_statement`, T-PG-IMMUT, IMMUT-READONLY-LOG (matrix) |
| DDL (`CREATE` / `ALTER` / `DROP` / `COMMENT`) | no (by guard) | same allowlist; all DDL lives in the destination module | `guard_rejects_each_denied_statement`, T-PG-IMMUT, IMMUT-READONLY-LOG |
| A second statement smuggled into one string (`SELECT 1; DROP …`) | no (by guard) | the guard refuses any `;` left after literals, dollar-quoted bodies, quoted identifiers and comments are removed | `guard_rejects_multi_statement`, `guard_ignores_literals_and_comments` |
| `CREATE TEMP TABLE` and other temp objects | no (by guard) | never issued, refused by the allowlist, and a read-only transaction refuses it at the server | `guard_rejects_each_denied_statement`, IMMUT-READONLY-LOG |
| A function with a side effect (`nextval`, `set_config`, `pg_notify`, `lo_creat` / `lo_from_bytea` / `lo_put`, `pg_advisory_lock*`, `pg_stat_reset`, `pg_create_logical_replication_slot`, `pg_logical_slot_get_changes`, `pg_terminate_backend`, `pg_reload_conf`, `dblink_exec`, …) | no (by guard) | **function allowlist**: every `name(` in a source statement must be one of the 33 functions the source actually calls (`count`, `md5`, `pg_get_viewdef`, `format_type`, `pg_column_size`, …), unqualified or `pg_catalog.`-qualified; anything else is refused, including a function the guard has never heard of and a quoted or otherwise-qualified name. Parenthesized syntax (`IN (`, `EXISTS (`, `ROW(`, `CAST(`, `ARRAY(`, `::numeric(10,2)`, `AS t(a, b)`) is recognised separately. A read-only transaction does **not** stop most of these at the server: `set_config` (and then an `INSERT`), `pg_notify`, advisory locks and `pg_stat_reset` succeed in one, and `lo_creat` / `lo_from_bytea` wrote on PostgreSQL 13 and 15 — the guard is what stops them. Sequence values are read from `pg_sequence` / `pg_sequences`, never advanced | `guard_refuses_every_function_outside_the_allowlist`, `guard_accepts_allowed_calls_and_parenthesized_syntax`, `every_statement_the_source_sends_passes_the_guard` (census: every SQL literal of the source modules, ≥ 50 statements), `assembled_statements_pass_the_read_only_guard`, `every_copy_shape_passes_the_read_only_guard`, T-PG-ORACLE (sequence rows compared) |
| Advisory locks, large objects, backend control, replication slots | no (by guard) | never issued; outside the function allowlist (see the row above) | `guard_refuses_every_function_outside_the_allowlist` |
| `LISTEN` / `NOTIFY` / `UNLISTEN` / `DISCARD` / `SECURITY LABEL` / `IMPORT FOREIGN SCHEMA` / `LOCK … IN SHARE MODE` | no (by guard) | never issued; their keywords are on the statement deny list | `guard_rejects_each_denied_statement`, IMMUT-READONLY-LOG |
| `SET` / `RESET` of a session GUC | no (by guard) | the session pins every GUC it needs in the startup options and never changes one afterwards; `SET` / `RESET` are on the deny list and `set_config` is outside the function allowlist. One `SET` reaches the server outside the guard: the constant `SET temp_file_limit = 0`, sent once per connection, before any other statement, by `ReadOnlyClient::forbid_temp_files` — a method that takes no SQL — and only when the role may lower that limit. It tightens a resource limit of the session itself (see "Spill to the source's `pgsql_tmp`") | `guard_rejects_each_denied_statement`, `guard_refuses_every_function_outside_the_allowlist`, `read_only_options_include_lock_and_statement_timeouts`, `read_only_client_has_no_write_methods`, `the_temp_file_guard_is_a_refused_set_and_its_probes_are_reads` |
| **Code planted in the source database**, run with the backup role's privileges: a `public.md5(text)` / `public.left(…)` / `public.count(…)` shadowing the built-in through `ALTER DATABASE … SET search_path = public, pg_catalog` (or `ALTER ROLE … SET`), a user-defined cast of a table's row type to `text`, an operator, a row-level-security policy whose expression calls a function | no (pinned) | a database owner can plant these with no privilege on the backup role, and each one runs as the backup role inside its read-only session — where `set_config('default_transaction_read_only', 'off', false)` reopens writing (reproduced on PostgreSQL 16 with a role holding only `pg_read_all_data`). The source session therefore starts with `search_path=pg_catalog,pg_temp` and `row_security=off` in its **startup options**, which outrank `ALTER DATABASE/ROLE … SET`, so every unqualified name resolves to `pg_catalog`; rows are rendered as `md5(ROW(t.*)::text)`, whose anonymous record type no user cast can target (only a superuser can create a cast from `record`); and a table whose row-level security would apply to the backup role **fails the run** (`query would be affected by row-level security policy`) instead of evaluating the owner's expression and silently copying a subset. Such a table needs a role that bypasses RLS (`BYPASSRLS`, the owner, or a superuser — `pg_read_all_data` does not) | `read_only_options_pin_search_path_and_row_security`, `checksum_sql_renders_rows_through_an_anonymous_record`, T-IMMUT-PG-HIJACK, T-IMMUT-PG-RLS (matrix) |
| `ANALYZE` / `VACUUM` / `REINDEX` / `CLUSTER` | no (by guard) | never issued; on the deny list, because they write catalog statistics or rewrite storage | `guard_rejects_each_denied_statement` |
| `pg_export_snapshot` | no (by guard) | the source never exports a snapshot. A cold run's statements are each their own implicit transaction; a hot backup holds one `REPEATABLE READ, READ ONLY` transaction per connection and shares it with nobody | `guard_rejects_each_denied_statement`, IMMUT-READONLY-LOG |
| A source role that *could* write (superuser, `INSERT` grants) | accepted, warned | the role is probed once per run and a warning names it; the tool never refuses a role the operator chose | `role_probe_query_text_is_read_only`, T-IMMUT-PG-LP |
| Spill to the source's `pgsql_tmp` | no (by design, enforced by the server when the role allows) | neither the fingerprint nor the data stream sorts: the fingerprint folds an order-independent commitment (§ "Fingerprint contract"), the data stream is read in heap order and the destination read-back compares an order-independent row commitment (`rb-postgres/src/rowset.rs`). The catalog queries, the only ones that sort, run with `work_mem=64MB`. When the role may (superuser; PostgreSQL 15+ `GRANT SET ON PARAMETER temp_file_limit`; or a DBA's `ALTER ROLE … SET temp_file_limit = 0`) every source session has `temp_file_limit = 0`, so a statement that would write a temporary file fails instead of filling the disk; the run logs which case holds | NOTEMP (matrix, enforced since 1.6.0), T-PG-FP2, T-PG-NOTEMP-LARGE (`e2e/postgres_no_temp_files.sh`: 256 MiB `bytea`, `work_mem=64kB`, cold + hot, zero temp files; the 1.5.2 sorted `COPY` is stopped), `rowset::tests`, `read_only_options_raise_work_mem_for_the_catalog` |
| Prepared transactions (`PREPARE TRANSACTION`) | no (by guard) | never issued; `PREPARE` is on the deny list | `guard_rejects_each_denied_statement`, IMMUT-READONLY-LOG |
| Replication slots / `pg_switch_wal` / restore points | no (by guard) | the module is logical and never touches WAL; the functions are outside the allowlist | `guard_refuses_every_function_outside_the_allowlist`, IMMUT-READONLY-LOG |
| Row locks (`FOR UPDATE` / `FOR SHARE` / `FOR KEY SHARE`) | no (by guard) | never issued; `UPDATE` and `SHARE` are on the deny list (the server would also refuse them in a read-only transaction) | `guard_rejects_each_denied_statement` |
| `BEGIN READ WRITE` overriding the read-only default | no (by guard) | the allowlist refuses every transaction-control statement. The only one the source ever sends is the constant `BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY` of a hot backup, through `ReadOnlyClient::begin_read_only_snapshot` — a method that takes no SQL | `guard_rejects_each_denied_statement`, `read_only_client_has_no_write_methods`, `the_snapshot_begin_is_read_only_and_refused_by_the_guard`, runtime-model review item (j), `docs/modules/POSTGRES.md` |
| Statistics counters (`pg_stat_*`) | accepted | reading moves them; the fingerprint normalizes planner estimates so autovacuum and `ANALYZE` cannot look like user mutation | `catalog_hash_ignores_estimate_drift_but_not_structure` |
| `ACCESS SHARE` locks held while `COPY` runs | accepted | a plain read lock. It does not change data, but it does block a concurrent `ALTER TABLE` / `DROP` for the duration of the copy, and a `lock_timeout` of 30 s bounds the opposite direction. A hot backup holds every lock it took until the run ends, because its snapshot transaction does | T-PG-TIMEOUT, T-PG-HOT |

### MongoDB

| Vector | Reachable by our code? | Guard | Evidence |
|--------|------------------------|-------|----------|
| Any write method of the driver (`insert_*`, `update_*`, `delete_*`, `replace_one`, `find_one_and_*`, `bulk_write`, `create_collection`, `create_index`, `drop`) | no (by type) | the source side holds `ReadOnlyClient`/`ReadOnlyDatabase`, which name the collection per call and never hand out a `Collection` or a raw `Database` | `read_only_database_exposes_no_write_methods`, T-IMMUT-LINT |
| `insert` / `update` / `delete` / `findAndModify` as a raw command | no (by guard) | `run_command` reads the command's first key and refuses anything outside the read allowlist (`collStats`, `listCollections`, `listIndexes`, `usersInfo`, `rolesInfo`, `dbStats`, `buildInfo`, `connectionStatus`, `hello`, `isMaster`, `ping`) | `run_command_rejects_write_commands`, T-MONGO-IMMUT |
| `create` / `drop` / `renameCollection` / `collMod` | no (by type and guard) | destination-only, and refused by the command allowlist | `run_command_rejects_write_commands`, T-MONGO-IMMUT |
| Index builds (`createIndexes` / `dropIndexes`) | no (by type and guard) | the source reads index specifications through `list_indexes` | `run_command_rejects_write_commands`, T-MONGO-IMMUT |
| Aggregation with `$out` / `$merge` | no (by guard) | the source runs no aggregation pipeline, and `aggregate` is not on the allowlist whatever its pipeline says | `run_command_rejects_write_commands`, T-MONGO-IMMUT |
| `applyOps`, `dropDatabase`, `killOp` and other admin mutations | no (by guard) | outside the allowlist | `run_command_rejects_write_commands` |
| Profiler collection writes (`setProfilingLevel`, `system.profile`) | no (by guard) | never issued and outside the allowlist; the e2e runs the server with profiling off so its log is evidence | `run_command_rejects_write_commands`, T-IMMUT-MONGO-LP |
| Reading a lagging secondary, which looks like source drift | no | the source client pins `readPreference=primary` and `readConcern=local`, overriding whatever the operator's URI asked for | `read_only_options_pin_primary_and_local` |
| Read commands used (`collStats`, `listCollections`, `listIndexes`, `usersInfo`) | yes, read-only | the allowlist accepts exactly these and refuses everything else | `run_command_accepts_each_allowlisted_command` |

### S3

| Vector | Reachable by our code? | Guard | Evidence |
|--------|------------------------|-------|----------|
| `PutObject` / multipart upload | no (by type) | the source holds `ReadOnlyS3`, a newtype over the SDK client with a method per read operation, none for a write, and no accessor for the inner client; uploads live in the destination | T-IMMUT-LINT, T-S3-IMMUT |
| `DeleteObject` / `DeleteObjects` | no (by type) | destination-only, and absent from `ReadOnlyS3` | T-IMMUT-LINT, T-S3-IMMUT |
| `CopyObject` | no (by type) | absent from `ReadOnlyS3` | T-IMMUT-LINT |
| `PutObjectTagging` / `PutObjectAcl` | no (by type) | the source only reads tags and ACLs (`get_object_tagging`, `get_object_acl`) | T-IMMUT-LINT, T-S3-IMMUT |
| `PutBucketPolicy` / `PutBucketVersioning` | no (by type) | the source only reads the bucket policy and its versioning status | T-IMMUT-LINT, T-S3-IMMUT |
| `CreateBucket` | no (by type) | destination-only | T-IMMUT-LINT, T-S3-IMMUT |
| A write reached from a read-side file through a raw SDK client | no | the whole read side is `crates/rb-s3/src/source.rs`, which the lint greps for every writing operation name; the lint now fails if that file disappears | T-IMMUT-LINT |
| Read calls used (`ListObjectsV2`, `HeadObject`, `GetObject`, `GetObjectTagging`, `GetObjectAcl`, `GetBucketPolicy`, `GetBucketVersioning`) | yes, read-only | the methods `ReadOnlyS3` exposes, which are these seven plus `GetBucketLocation` — carried on the wrapper so that a read nobody issues today still cannot arrive from a raw client, and consequently absent from the least-privilege policy below; a read-only credential is the deployment guard on top: any write is `AccessDenied` at the service | T-IMMUT-S3-LP |

### Filesystem

| Vector | Reachable by our code? | Guard | Evidence |
|--------|------------------------|-------|----------|
| Access time (atime) | no, unless allowed (symlinks excepted) | files are opened `O_RDONLY | O_NOATIME` and directories are listed through a descriptor opened `O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_NOATIME` — listing is a read, and the walk lists every directory on each of the three source passes, which through a plain descriptor moved every directory's atime. When the kernel refuses `O_NOATIME` (not the owner, no `CAP_FOWNER`) the run fails during analysis or the first fingerprint — before any transfer — unless `--allow-atime-updates` (`RUST_BACKUP_ALLOW_ATIME_UPDATES`, `allow_atime_updates` in YAML) accepts the change, which also logs `atime updates on the source accepted by --allow-atime-updates` once. Two limits remain: `readlink(2)` touches a symlink's own atime and has no `O_NOATIME`, and NFS (and some FUSE filesystems) ignore the flag; a `noatime` mount is the remedy for both | `the_walk_leaves_directory_access_times_alone`, `a_foreign_directory_is_refused_unless_atime_updates_are_accepted`, `noatime_eperm_is_refused_without_flag`, `noatime_eperm_falls_back_with_flag`, `noatime_open_succeeds_for_owner`, T-FS-ATIME (`M-FS-32`, `M-FS-32/root-pass`: every file and directory atime aged three days back, then compared by `lstat` alone) |
| Content, mode, ownership, mtime | no | the source opens read-only and never writes; the destination writes only under its own root | T-FS-IMMUT |
| Change time (ctime) | no | nothing in the source path changes an inode | T-FS-IMMUT |
| Extended attributes | no | read-only; xattrs are copied, never written on the source | T-FS-IMMUT |
| Advisory locks (`flock`, `fcntl`) | no | never taken | T-FS-IMMUT |
| `mmap` writes | no | files are read with ordinary `read` calls | T-FS-IMMUT |
| Symlink following outside the root | no | the walk resolves entries under a checked root and copies symlinks as symlinks | T-FS-OWN |
| Temporary files on the source | no | nothing is staged anywhere (I-NOTEMP) | T-HYGIENE |

## Hot backup: the one opt-out

`--hot-backup` (every module, both peers) is for a source that cannot be
stopped. Its application keeps writing, so the fingerprint audit would fail
every run; the session therefore **skips it** — it does not measure and ignore,
it does not measure — and says so in a warning and in the `BACKUP VERIFIED (hot
backup)` headline, which never claims an unchanged source. A segmented run
skips both levels of the audit (run and segment fingerprints).

What still holds:

- **Nothing written by this tool.** Every guard in the tables above stays on:
  the read-only types, the PostgreSQL statement allowlist and read-only
  session, MongoDB's read-only commands, the S3 client's read-only operations,
  the filesystem's read-only opens.
- **Each item is a state the source really held.** How much more depends on
  what the backend can offer:

  | Module | What the copy is |
  |---|---|
  | PostgreSQL | one consistent instant per database: each is read through one `REPEATABLE READ, READ ONLY` snapshot, so the plan, the row counts and every `COPY` describe the same state. Nothing is ever skipped. |
  | MongoDB | each collection is read by one cursor; a document written during the run may or may not be in the copy. Collections are not consistent with each other. Nothing is skipped. |
  | S3 | each object is read whole under `If-Match` on the ETag it was planned with. One replaced (412, or a changed size) or removed (404) by then is **skipped**. Objects written after the listing are not in the copy. |
  | filesystem | each file is read whole; one removed, replaced by another kind of entry, or resized by then is **skipped**. A file rewritten in place at the same size is copied as it reads. Entries created after the walk are not in the copy; ones that vanish during the walk are left out of the plan. |

- **A skip is explicit, never silent.** The source sends a `ItemSkipped` frame
  in place of the item's end; the destination discards what arrived of it
  (and, for a file, its hard links; for an S3 object, the multipart upload and
  — with `--overwrite` — an older copy at its key). Each skip is named in a
  warning on the source (the first 100; the rest at debug level), and both
  peers count them in the verification record (`items skipped: N`). A cold run
  refuses an `ItemSkipped` frame: the skip exists only in a hot plan — or for
  a best-effort destination ([below](#a-best-effort-destination---dangerous-skip-verify)).
- **The read-back is as strict as a cold one for what was copied.** Every
  restored item is checked against the bytes and BLAKE3 digest the source read;
  only the skipped items are left out of the comparison.
- **Consent on both sides.** The plan is `HotSnapshot`; a destination without
  its own `--hot-backup` fails it at preflight (exit `3`) before applying
  anything.

What is given up is the proof that the source did not change — by construction
it did — and, outside PostgreSQL, a single instant: the copy is item by item
consistent, not as a whole. A 1:1 copy needs the application stopped and a
cold run. On PostgreSQL the snapshot also holds back vacuum and DDL on the
tables already read for the length of the run. Evidence: T-PG-HOT
(`e2e/postgres_hot_backup.sh`), T-HOT (`e2e/hot_backup_test.sh`: filesystem,
S3 and MongoDB under writes), `a_hot_backup_skips_the_immutability_audit`,
`a_hot_plan_fails_preflight_without_destination_consent`,
`a_source_whose_plan_mode_contradicts_its_hot_flag_is_refused`,
`snapshot_pool_reads_one_state_while_another_session_writes`,
`a_hot_segmented_run_skips_what_changed_and_is_never_audited`,
`a_cold_run_cannot_skip_an_item`, `a_skipped_item_is_discarded_and_only_where_allowed`,
`a_hot_backup_skips_the_files_that_changed_under_it`,
`a_hot_restore_holds_nothing_for_a_skipped_file`,
`only_a_hot_backup_skips_and_only_a_changed_object`.

## A best-effort destination (`--dangerous-skip-verify`)

`--dangerous-skip-verify` gives up the *destination's* guarantees — the
read-back, stopping at the first failure, removing an uncertified copy — and
none of the source's. It is a destination parameter: a source given it ignores
it and says so. The destination announces it in the plan exchange, and the
source then:

- opens, reads and refuses exactly as in any other run, through the same
  read-only guards (the tables above): nothing about the flag reaches a code
  path that could write;
- **is audited as in any other run**: a cold run measures the fingerprint
  before and after and fails with `SourceMutated` (exit `6`) on any drift — a
  best-effort destination never hides a changed source; a hot plan skips the
  audit for the hot-backup reason, not this one;
- may give up an item it cannot read — an unreadable file in a hot walk, an
  S3 object it cannot `GET` — with `ItemSkipped` instead of failing, because
  the destination will record it rather than certify a copy without it. A
  non-best-effort destination still refuses that frame in a cold plan, and the
  source never sends it to one;
- reports `BACKUP COMPLETED — NOT VERIFIED: source unchanged; …`, never
  `VERIFIED`.

A source older than 1.9.0 cannot announce that it knows the difference and
would call the copy verified, so a best-effort destination refuses it before
anything is written. Evidence: `best_effort_test.rs` (T-BEST1–8:
`a_best_effort_restore_never_hides_a_changed_source`,
`the_source_gives_up_an_item_only_for_a_best_effort_destination`,
`a_best_effort_destination_refuses_a_source_that_would_call_it_verified`, …)
and `e2e/dangerous_skip_verify.sh`, whose PostgreSQL, MongoDB and S3 cases
prove from the server log or trace that the source saw only reads, and whose
every case checks the source unchanged.

## Fingerprint contract

One measurement before the run, one after — on every exit path. What is hashed
differs per module, because "the same state" means something different for each
backend:

| Module | What is hashed | Cost per measurement | On drift |
|--------|----------------|----------------------|----------|
| PostgreSQL | the structural catalog (planner estimates normalized out) plus, per data-bearing table, the row count and an order-independent 128-bit commitment (the wrapping sum of `md5(row)`); prefix `rust-backup/pg-fingerprint/v2` | one full read of every table, streamed and folded client-side — no server sort, no temporary file — over `audit_jobs` connections per database; on PostgreSQL 14+ a table over 256 MiB is read in `ctid` block ranges. The sum makes the digest identical however the rows were split. The analysis reuses the pre-run catalog and row counts. Columns left out of the copy with `omit_columns` are hashed all the same: the audit is built from the catalog, not from the plan | `SourceMutated`, exit `6`; a destination that already applied the payload drops the databases it created |
| MongoDB | per collection: the document count and an order-independent 128-bit commitment (the wrapping sum of the first 128 bits of each raw document's BLAKE3; `_id` is unique, so the set of documents is the collection), plus the catalog; a capped collection, whose order is state, is hashed in `$natural` order instead; prefix `rust-backup/mongo-fingerprint/v2` | one full read of every collection in storage order, `audit_jobs` reads at a time; a collection over 256 MiB is read in `_id` ranges. The analysis reuses the pre-run catalog | `SourceMutated`, exit `6` |
| S3 | the object listing (key, size, etag, metadata) and the bucket policy; prefix `rust-backup/s3-fingerprint/v2`. With `listing_only`, the listing alone: key, size, ETag, storage class and last-modified time per object, no `HeadObject` | one listing plus a `HeadObject` per object — the listing alone with `listing_only` (the analysis reuses the pre-run one); object bodies are not re-read, but every `GetObject` carries `If-Match` with the planned ETag | `SourceMutated`, exit `6` |
| Filesystem | per entry: path, kind, size, mode, uid, gid, mtime (with nanoseconds), link target, hardlink target, device number, and the file's contents as the BLAKE3 of each 256 MiB segment, in order (the last segment reads to end of file); prefix `rust-backup/fs-fingerprint/v2` | one full read of the tree by `audit_jobs` threads — so a run reads the source three times in total (baseline, stream, audit), which is the dominant cost on large trees. The analysis reuses the pre-run walk | `SourceMutated`, exit `6` |

Two properties matter as much as the content:

- **It runs on failure too.** An aborted transfer is exactly where a
  half-written source would hide, so the audit runs on the error path as well as
  on success.
- **It runs after a panic.** A panic in the source pipeline must not be a way to
  skip the audit. `rb_core::session::run_source_limited` runs the whole source
  pipeline inside `catch_unwind`, so an unwind becomes an ordinary error and
  takes the same failure path: the source is fingerprinted again and the run
  reports `SourceMutated` if it drifted, otherwise
  `source pipeline panicked: <message>` (exit `1`). The destination is aborted
  either way, so a panic cannot leave a certified copy behind
  (T-IMMUT-PANIC: `panic_in_stream_out_still_runs_the_after_audit`,
  `panic_with_mutated_fingerprint_reports_source_mutated`).

### Segmented runs (filesystem, S3)

A source larger than one plan (more than 100 000 entries or objects) runs as
one run cut into segments (`rb_core::session::run_segmented_source`). The audit
is then split in two levels, so that a run of millions of items is still
measured as a whole without reading it all three more times:

| Level | Filesystem | S3 | When |
|-------|------------|----|------|
| run fingerprint | metadata-only walk of the whole tree: per entry path, kind, size, mode, uid, gid, mtime, link targets, device number, **inode, link count and ctime**; prefix `rust-backup/fs-run-fingerprint/v1` | listing-only pass: per object key, size, ETag and last-modified time, plus the bucket policy; prefix `rust-backup/s3-run-fingerprint/v1` | filesystem: before the first segment (the layout) and after the last — and on every failure path. S3 (progressive, 1.7.0): hashed by the one listing that cuts the segments, as it streams past, and measured again after the last segment over the whole bucket; on a failure path, over the keys through the last segment the run took from the listing |
| segment fingerprint | the single-run fingerprint of the segment's range, contents included, plus the metadata of the directories above it | the single-run fingerprint of the segment's key range (HEAD per object; the listing alone with `listing_only`) | before and after each segment's transfer. S3: the one before is read from the objects the listing cut the segment with (no second listing); the one after lists the range afresh |

**S3: progressive runs (1.7.0).** The segments are cut while the bucket is
listed (`rb_core::session::run_progressive_source`, `rb-s3/src/progressive.rs`),
so the baseline the audits compare against is the listing itself, taken before
any byte of the segment moves: a write between that listing and the segment's
transfer fails the segment's closing audit, exactly like a write during it.
The run fingerprint each segment is handed with covers the keys up to that
segment's bound (`after < key <= upto`), and `run_fingerprint_through` lists
exactly that range again, so the two measure the same set of keys whatever
was written beyond it. After the last segment that range is the whole prefix:
the closing run audit is the same full listing as before 1.7.0. A run that
fails part-way audits the keys through the last segment it took from the
listing: the part of the bucket not listed yet was never read by the transfer,
and there is no baseline to compare it with. The next segment is prepared —
its baseline read — while the current one is transferred; both reads are
read-only (`ReadOnlyS3`) and touch different key ranges (T-SEG*:
`a_progressive_*` in `segment_test.rs`; e2e HOT-S3-02, HOT-S3-04).

**S3 `listing_only`.** The listing-based fingerprint is as strong as the
HEAD-based one for what either hashes: the metadata a HEAD shows can only be
changed by writing the object again (a copy onto itself), which moves its
last-modified time even when ETag and size stay. Neither sees a tag or ACL
change (`PutObjectTagging`, `PutObjectAcl`), which moves nothing a listing or
a HEAD reports. Each object's headers are then taken from the `GetObject` that
reads its bytes, under `If-Match` on the listed ETag, so the copy carries the
headers the bytes were stored with, and the closing audit fails a run in which
they changed (T-S3-LISTING, HOT-S3-04).

The run fingerprint sees every write the single-run fingerprint sees, through
a value the writer cannot choose: a file's ctime is moved by the kernel on
every content or metadata change and no system call sets it back, and an S3
write always yields a new ETag or last-modified time. A segment changed while
it streams fails at its own audit; a change anywhere else — including a segment
verified long before — fails at the run audit. Both are `SourceMutated`, exit
`6`, and the destination certifies nothing (T-SEG*: `segment_test.rs`,
`the_run_fingerprint_sees_a_rewrite_that_hides_its_mtime`; e2e: a byte flipped
in an already-verified segment with its mtime put back, and an S3 object
rewritten in an already-verified segment, both exit `6`).

## Least-privilege deployment

The guards above are properties of this code. These recipes make the *server*
refuse a write even if the code were wrong.

### PostgreSQL 14 and later

```sql
CREATE ROLE rb_ro LOGIN PASSWORD 'change-me';
GRANT pg_read_all_data TO rb_ro;
GRANT CONNECT ON DATABASE app TO rb_ro;
```

### PostgreSQL 10 to 13

`pg_read_all_data` does not exist yet, so grant per schema — and remember that a
schema created after the grant needs it again:

```sql
CREATE ROLE rb_ro LOGIN PASSWORD 'change-me';
GRANT CONNECT ON DATABASE app TO rb_ro;
-- for every non-system schema:
GRANT USAGE ON SCHEMA public TO rb_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO rb_ro;
GRANT SELECT ON ALL SEQUENCES IN SCHEMA public TO rb_ro;
```

Optionally, pin the role's own `search_path` too. The session already pins it
in its startup options, which no `ALTER DATABASE … SET` can override; this
second pin is one a database owner cannot change at all (`permission denied
to alter role`):

```sql
ALTER ROLE rb_ro SET search_path = pg_catalog;
```

Tables with a row-level-security policy that applies to `rb_ro` cannot be
read by it: the session runs with `row_security=off`, so such a table fails
the run rather than have the policy's expression — the table owner's code —
evaluated by the backup role. Back them up with the owner, a superuser or a
`BYPASSRLS` role; `pg_read_all_data` does not bypass RLS.

The role needs no superuser attribute, no `CREATEDB` and no `CREATEROLE`. The
run warns when the source role has any of them, or any write grant, because a
guard you can verify beats a guard you trust: `warn_if_role_can_write`
(`crates/rb-postgres/src/connect.rs`) probes the role once per run and logs
`source role <user> can write to the source; a read-only role is recommended`.
The recipe above is the one `T-IMMUT-PG-LP` runs, on 10, 13, 14, 16 and 18.

### MongoDB

A `read` role on each copied database, plus `viewUser`/`viewRole` on it so the
plan can record the database's user inventory. Nothing cluster-wide: the source
never runs `listDatabases` or `serverStatus`, and `buildInfo`, `hello` and `ping`
need no privilege at all.

```javascript
use admin
db.createRole({
  role: "rbView",
  privileges: [
    { resource: { db: "app", collection: "" }, actions: ["viewUser", "viewRole"] }
  ],
  roles: []
})
db.createUser({
  user: "rb_ro",
  pwd: passwordPrompt(),
  roles: [{ role: "read", db: "app" }, { role: "rbView", db: "admin" }]
})
```

Without `rbView` the backup still runs: the user probe is best-effort and the
plan then records no users, which is a silent gap rather than an error. Point the
tool at this user with `--user rb_ro --auth-db admin` and the password in
`RUST_BACKUP_PASSWORD` (T-IMMUT-MONGO-LP runs exactly this recipe and reads the
server's own command log back).

### S3 / MinIO

A credential whose policy allows only the read actions the source issues:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket", "s3:GetBucketPolicy", "s3:GetBucketVersioning"],
      "Resource": ["arn:aws:s3:::app-bucket"]
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:GetObjectTagging", "s3:GetObjectAcl"],
      "Resource": ["arn:aws:s3:::app-bucket/*"]
    }
  ]
}
```

`s3:GetBucketVersioning` is not optional: the refusal of versioned buckets is
decided on it, so a backup cannot start without it. `s3:GetObject` also covers
`HeadObject`. On **MinIO**, drop `s3:GetObjectAcl` — MinIO rejects it as an
unsupported action and authorizes `GetObjectAcl` under `s3:GetObject`; that
5-action policy is what `rb_minio_readonly_policy` in `e2e/lib.sh` installs for
T-IMMUT-S3-LP, which then reads MinIO's own API trace back and checks that the
same credential is refused a write. Losing `s3:GetBucketPolicy` is tolerated by
the tool — the plan records no policy and a `WARN` line says why — which makes
it a fidelity loss, so it belongs in the recipe. Only a 403 (or a provider that
does not implement policies) is tolerated: any other failure to read the policy
fails the run, so neither the plan nor the post-run fingerprint ever reads a
transient error as "no policy". Pass the keys through
`RUST_BACKUP_ACCESS_KEY` / `RUST_BACKUP_SECRET_KEY`, never as flags.

### Filesystem

Run as the owner of the tree, or as root. Either lets the source open files with
`O_NOATIME`, so a backup leaves no trace at all; otherwise the run fails and
has to be told explicitly that moving access times is acceptable, with
`--allow-atime-updates` (`RUST_BACKUP_ALLOW_ATIME_UPDATES`, or
`allow_atime_updates: true` in a session file).

## Guard architecture

Four layers, each with its own failure mode, so no single mistake removes the
invariant:

1. **Types.** The source side of each module holds a read-only wrapper that does
   not expose a write call, so a write is a compile error rather than a run-time
   accident: `ReadOnlyClient` (PostgreSQL), `ReadOnlyClient`/`ReadOnlyDatabase`
   (MongoDB) and `ReadOnlyS3` (S3).
2. **Allowlists.** Where the backend takes a statement or a command name as
   data, the text is checked before it is sent: a statement head that is not
   `SELECT` / `WITH` / `SHOW` / `TABLE` / `VALUES` / `COPY … TO STDOUT`, a call
   to a function outside the 28 the PostgreSQL source uses, or a command name
   outside the read list, is refused with a named error that says why
   (`I-IMMUT guard refused …`). PostgreSQL's `guard_read_only` and MongoDB's
   `guard_read_command` are both in place, and a census test feeds every SQL
   statement of the PostgreSQL source modules through the guard. On
   PostgreSQL the session also pins `search_path=pg_catalog,pg_temp` and
   `row_security=off`, so no name in an allowed statement can resolve to code
   the database's owner planted.
3. **A lint in the gates.** `scripts/source_readonly_lint.sh` greps every
   source-side file — the wrappers included — for write calls, so a new call
   site is caught even if it type-checks. It runs inside `scripts/gates.sh`,
   together with its own `--selftest`: a lint that can no longer detect an
   injected write fails the gate instead of passing quietly (T-IMMUT-LINT).
4. **Server-side evidence.** The e2e suite runs each source under the
   least-privilege identity documented above — so the server would refuse a
   write anyway — and then reads the *server's* own record of the session back
   to prove none was attempted: `rb_pg_assert_readonly_log` over the PostgreSQL
   log (`log_statement=all`), `rb_mongo_assert_readonly_log` over a mongod
   started with `--profile 0 --slowms 0`, and
   `rb_minio_assert_readonly_trace` over `mc admin trace --json`. Each
   assertion also fails when its window is empty, because silence is not
   evidence; the MongoDB one classifies `aggregate` by its pipeline, since the
   driver implements `count_documents` as a read-only aggregate and such a read
   must not be reported as a write.

Test IDs: `T-PG-IMMUT`, `T-MONGO-IMMUT`, `T-S3-IMMUT`, `T-FS-IMMUT`,
`T-FS-OWN`, `T-PG-FP2`, `T-PG-TIMEOUT`, `T-FS-ATIME`, `T-IMMUT-PG-LP`,
`T-IMMUT-PG-HIJACK`, `T-IMMUT-PG-RLS`, `T-IMMUT-MONGO-LP`, `T-IMMUT-S3-LP`,
`T-IMMUT-LINT`, `T-IMMUT-PANIC`.

## A destination pointed at the source

Nothing above can stop the one operator error that destroys a source outright:
a **destination** whose parameters name the source host, bucket or directory,
run with `--overwrite`. The destination drops the plan's PostgreSQL databases
(terminating their sessions), drops MongoDB collections, deletes S3 objects
under the prefix or empties a filesystem root — before the first payload byte.

An overwrite is therefore confirmed by name, never by `--yes`. After preflight
the destination shows what it is about to overwrite — module, server, bucket
or root, account, and what overwriting does on that backend (from the module's
`Destination::overwrite_target`, never carrying a credential) — next to the
source the plan comes from and what preflight found there, and the operator
types the destination's own name back (`host:port`, the bucket, the root).
Unattended runs give that name ahead with `--confirm-overwrite`
(`RUST_BACKUP_CONFIRM_OVERWRITE`, `confirm_overwrite:` in YAML); a name that
does not match, or no name and no terminal, stops the run before the transport
opens. A caller of the session library that cannot show the operator the
target (`run_destination`, `run_destination_with_accept`) has every overwrite
refused. Tests: `an_overwrite_is_refused_by_a_policy_that_cannot_show_it`,
`a_reviewed_overwrite_is_shown_the_target_and_the_preflight`,
`an_overwrite_is_confirmed_by_name_or_refused_before_connecting`,
`the_overwrite_prompt_wants_the_destination_typed_back`, `M-FS-OVERWRITE`. The
matrix documents `docs/testing/POSTGRES_MATRIX.md` and
`docs/testing/FILESYSTEM_MATRIX.md` carry the per-row detail.
