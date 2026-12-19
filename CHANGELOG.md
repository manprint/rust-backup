# Changelog

## Unreleased

- **S3: a listing slow under its own load no longer fails the analysis.** A
  1.9.0 `run` with an S3 source (`--listing-only`, `--hot-backup`) failed
  after six minutes with `[Analyze] list S3 bucket "…": dispatch failure:
  timeout: HTTP read timeout occurred after 120s`: a MinIO RELEASE.2022 on a
  busy VM took about four minutes for the first page of each of an Odoo
  filestore's `filestore/xx/` levels when 32 were listed at once, against
  ten seconds with 8.
  - The listing starts with 16 requests in flight instead of 32
    (`RUST_BACKUP_S3_LIST_CONCURRENCY`, 1 to 256), and every page the server
    leaves unanswered halves them, down to one, with a `WARN` (`the server
    is slow to answer under the listing's load; N request(s) at a time from
    now on`).
  - Each request for the same page waits twice as long as the one before:
    2, 4, 8 and 16 minutes with the default `RUST_BACKUP_S3_RESPONSE_TIMEOUT`.
    A stuck request is still given up after the first.
  - A listing request has no SDK response timeout of its own: it fired at
    the same instant as the listing's and failed the analysis with a
    `dispatch failure` instead of the page being asked again.
  - A listing that is dropped — its run failed — stops asking at once; the
    levels of the failed analysis kept asking for minutes.
- **A source that fails before its plan tells the destination why.** The
  destination saw the plan stream close and failed with `[Connect] expected
  Plan frame, got None` (exit 7), which in a session running both sides
  outranked the source's own error. It now fails with `the source stopped
  before sending its plan: <reason>` (exit 1). A destination that does get
  a closed stream says the source's log has the reason.
- **No session or parameter key is ignored any more.** A key written with
  `-`, as the CLI flags are (`dangerous-skip-verify: true`), is the `_`
  setting it names, at every level of a session file and in `-P`; up to
  1.9.0 it was ignored without a word, and a destination given
  `dangerous-skip-verify: true` verified its restore. A key that names no
  setting — at the top level, in `server:`, a target, its `transport:`, or
  its module's `params:` — stops the run before any target starts (exit 2),
  naming the closest setting. Top-level `x-` keys (anchor holders) are
  allowed; YAML merge keys (`<<`), which were never applied, are refused.
  Each module names its parameters (`BackupModule::param_names`, read from
  its params struct's `Deserialize`).

## 1.9.0

- **New: `--dangerous-skip-verify`, a best-effort restore on every
  destination** (`RUST_BACKUP_DANGEROUS_SKIP_VERIFY`, `dangerous_skip_verify:`
  in YAML; postgres, mongodb, filesystem, s3). For a destination that cannot
  take a certified copy — an older PostgreSQL than the source, objects the
  destination refuses, partial permissions — when a partial copy is worth
  more than none. **Dangerous:** nothing is verified.
  - Every failure the restore can survive is recorded in an `ERROR` line and
    the restore goes on with the next step: a failed preflight check, a DDL
    statement, a table, a document (named by `_id`), an index, a file or its
    metadata, an object, the bucket policy.
  - Nothing the run wrote is ever removed — not at the end, not after an
    error, not on `SIGINT`/`SIGTERM`. Only `--overwrite` deletes, what it
    always deleted, before the first byte. An unfinished S3 multipart upload
    is still aborted.
  - Nothing is read back. Both peers print `… COMPLETED — NOT VERIFIED`, a
    `BEST-EFFORT RESTORE REPORT` lists what failed (up to 1000 lines on the
    destination, 100 on the source), and the run exits `0` with
    `status="unverified"`. In a session the target counts as done and is shown
    `done, NOT VERIFIED (--dangerous-skip-verify: see its report)`.
  - The run stops only when it cannot go on: the source channel is lost, the
    destination backend is gone, the operator interrupts. It then keeps what
    it wrote and prints the report as `run STOPPED`.
  - Guards still refuse the plan (exit `3`): an existing database or
    collection, a non-empty root, a missing bucket, an existing object or
    bucket policy — unless `--overwrite`.
  - PostgreSQL: each table is probed before its `COPY`, a refused `COPY` is
    rolled back by the server and its connection replaced, post-data runs one
    statement at a time. MongoDB: a refused document costs only itself; TTL
    indexes are still built.
  - **The source is never touched.** The flag is the destination's: the
    source stays read-only and is audited as in any other run (a changed
    source is still exit `6`). It may give up an item it cannot read (a file
    on a hot walk, an S3 object) with `ItemSkipped`, only for a best-effort
    destination. A source older than 1.9.0 would call the copy verified, so
    a best-effort destination refuses it (exit `4`).
  - New e2e `dangerous_skip_verify.sh` (T-DSV, every module; CI job
    `dangerous-skip-verify`, and in `full_matrix.sh`), unit tests T-BEST1–8.
- **S3: no request waits forever.** A run to a MinIO of 2022 stood for hours
  at `[segment 13/?] verify: reading the restored data back … (100.0%)  0 B/s`:
  MinIO's cached listing had lost a block (`.metacache/…/part.1 returned
  'file not found'`, four times a second), and it never answered the
  `ListObjectsV2` of the segment's verification that carried that listing's
  continuation token. Nothing bounded the wait but the 24 h verification
  timeout.
  - Every S3 request now waits for the first byte of its answer for
    `RUST_BACKUP_S3_RESPONSE_TIMEOUT` seconds at most (default 120). A
    request that times out is retried by the SDK on a new connection.
  - A listing page left unanswered is asked again as a fresh listing from
    the last key received (`start-after`), without the continuation token,
    so the server does not go back to the broken cache; every name is still
    listed once. Each retry logs a `WARN` naming the level; after four
    unanswered requests for one page the run fails with `S3 listing of
    "<level>" stalled: …`, instead of waiting.
  - Uploads (`PutObject`, `UploadPart`) are exempt: the timeout counts from
    the start of the request, and a part sent over a slow link would
    otherwise time out while still being sent.
  - When the read-back ends before the segment's listing, the destination
    says it is waiting for that listing: the progress line stands at 100 %
    from there.
  - New e2e `s3_stalled_requests.sh` (in `full_matrix.sh`): MinIO behind a
    fault proxy that leaves token pages and a read-back GET unanswered and
    slows uploads, and one that answers no listing at all.

## 1.8.1

- **PostgreSQL: roles that already exist on the destination get the source's
  state.** A restore into the official image started with
  `POSTGRES_USER=odoo` failed after the whole transfer with
  `catalog.roles["odoo"].replication source=false destination=true`. There,
  `odoo` is the bootstrap superuser, with `REPLICATION` and `BYPASSRLS`; the
  source's `createuser -s odoo` has neither. `CREATE ROLE` failing with
  `duplicate_object` used to be swallowed, so the existing role kept its own
  attributes.
  - The destination now probes the plan's roles that exist and gives each
    the source's attributes (`ALTER ROLE … WITH`), settings (`RESET ALL`,
    then the source's), comment, and memberships among the plan's roles. On
    PostgreSQL 16+ grants are matched by grantor, and the restore's own grant
    is updated in place (`GRANT … WITH ADMIN x, INHERIT y, SET z`).
    Passwords are never touched.
  - The preflight names each existing role and what it will be given.
  - Some fields are never changed, because changing them would break the
    cluster or the restore:
    - the restoring account and the bootstrap superuser keep `SUPERUSER`,
      `LOGIN` and no expiry;
    - a restoring account that is not a superuser also keeps what the restore
      relies on.
  - A kept field, or a change the server refuses, no longer fails the
    restore. It is accepted by the read-back for that field only, and
    reported as a `deviation:` on `RESTORE VERIFIED` and `BACKUP VERIFIED`.
    Every other field, and every role the restore created, is compared
    exactly as before.
  - Roles and memberships are sorted the same way on both sides before the
    comparison, whatever each cluster's collation.
- **PostgreSQL: copied role and database settings cannot stop the restore.**
  - Destination sessions start with `default_transaction_read_only=off`,
    `lock_timeout=0`, `idle_in_transaction_session_timeout=0` and
    `role=none`, plus `transaction_timeout=0` on 17+. Startup options outrank
    `ALTER DATABASE/ROLE … SET`, so a copied `default_transaction_read_only =
    on`, or a `lock_timeout` or `role` set on the restoring role, no longer
    blocks the load.
  - The read-back adds `role=none`.
  - The source's sessions are unchanged.
- **PostgreSQL: `--keep-uncertified` (destination,
  `RUST_BACKUP_KEEP_UNCERTIFIED`).** By default a restore that is not
  certified drops the databases it created. With the flag they are kept, each
  named in an `ERROR` line that says whether it holds an INCOMPLETE copy
  (failed load) or a complete but UNVERIFIED one (failed verdict). The run
  still fails with its original exit code.
- **Sessions: a failed target never interrupts the others.** `fail_fast`
  used to abort every running target, so a PostgreSQL verify failure also
  killed an S3 transfer in the same session.
  - Now it only stops starting new targets. Running ones go to their end and
    are certified.
  - Targets left in the queue are reported as `not started`, in the status
    board and in the final error.
  - Without `fail_fast` every target is tried, also sequentially.
  - A panicking target fails alone.
  - The exit code is still that of the most severe failure.
- **Tests.**
  - `e2e/postgres_existing_roles.sh [MAJOR [DEST_MAJOR]]` (T-PG-ROLES,
    T-PG-UNCERT). Verified on 10, 13, 16, 17, 18 and 19, and on 13→16 and
    10→18. Added to the e2e workflow.
  - `e2e/session_two_targets.sh` proves a running target survives
    `fail_fast`.
  - New unit tests: role reconciliation, guards, read-back acceptance, the
    session scheduler and the status board.

## 1.8.0

- **PostgreSQL: copy without some columns (`--omit-column`,
  `--accept-omitted-columns`).**
  - **Source.** A column named `[database.]schema.table.column` is read as
    `NULL`, so its values never leave the host. A test environment can then
    take production without, for example, Odoo's document bodies
    (`muk_dms_file.content_binary`).
    - The table's plan item becomes a `partial_table`. It names each omitted
      column with the values and bytes that stay behind, measured in one scan
      that does not read TOAST.
    - An entry that names no column of the plan omits nothing, and the log
      says so.
    - Analysis refuses a column it cannot omit and names the reason: one that
      is NOT NULL, generated, or in a partitioned table, or that an index,
      constraint, materialized view, generated column or sequence depends
      on.
  - **Destination.** It accepts such a plan only with
    `--accept-omitted-columns`; without it the preflight refuses, `--yes` or
    not. A destination before 1.8.0 refuses the plan at preflight
    (`unknown postgres item kind partial_table`). Nothing is written in
    either case.
  - **Verification.** The read-back reads the restored column as stored, and a
    count proves that no row holds a value in it. Each column is reported as a
    `deviation:` of `RESTORE VERIFIED`, on both peers.
  - **Immutability audit.** Unchanged: it still reads every column.
  - **Read-only guard.** The function allowlist gains `sum`, `pg_column_size`
    and `pg_describe_object`.
  - New e2e test: `postgres_omit_columns.sh`, run in CI on PostgreSQL 10 and 17.

- **A destination's refusal of a plan it cannot read is no longer lost.** It
  was sent and the process exited at once, so the source could see the plan
  stream end without an answer (`expected PlanAck, got None`) instead of the
  reason; the destination now waits for the source to take it, as every other
  refusal already did. Against a destination that predates progressive runs
  (1.2..=1.6, which still exit at once), the source adds to that bare error
  that both peers need 1.7.0 or later. Seen as a CI flake of
  T-S3-PROGRESSIVE-OLD-PEER against the 1.6.1 image.

## 1.7.1

Faster destination finalize and verify for PostgreSQL and S3, and each side now
logs where its transfer time went. Nothing changes on the wire: a 1.7.1 peer
works with a 1.7.0 one.

- **core: transfer time split.** At the end of each plan (each segment of a
  segmented run) the source logs `transfer time …: reading the source …,
  waiting for the destination and the network …, held back by --max-rate …`
  and the destination `restore time …: preparing …, receiving … (waiting for
  the source and the network …, writing to the destination …), finishing after
  the last byte …`, with a `bound_by` field naming the largest share
  (`rb-core/src/timing.rs`). The progress line's rate alone could not tell
  which side set the pace.
- **postgres destination: asynchronous commit during the restore.** Restore
  sessions run with `synchronous_commit=off`: each of the restore's thousands
  of one-statement transactions (comments, grants, owners, constraints) no
  longer waits for its own WAL flush — about 9 ms each on a production
  restore whose disk was shared with the load. Once loaded, one synchronous
  commit (`pg_logical_emit_message`, which touches no table and no catalog)
  flushes the whole cluster's WAL before the read-back starts; a role that may
  not call it gets a warning, and the server's WAL writer flushes the commits
  within moments anyway.
- **postgres destination: `--maintenance-work-mem` (default `512MB`) and
  `--work-mem` (default `64MB`)** for the restore's sessions: index builds
  (PostgreSQL's default is 64 MB) and foreign-key validation and
  materialized-view refreshes (4 MB) sort in memory instead of spilling to the
  destination's disk. `server` keeps the server's own value; anything but a
  plain size (`512MB`, `2GB`) is refused before connecting. Session settings
  only.
- **postgres destination: parallel read-back, `--verify-jobs` (default 4).**
  The verify phase reads a database's restored tables over up to 4
  connections, largest first, and on PostgreSQL 14+ splits a table over
  256 MiB into `ctid` block ranges exactly as the source's audit does; the row
  commitments of the parts merge into the one a single read gives
  (`RowSet::merge`), so the proof is unchanged. One huge table no longer holds
  the whole verify on one connection. The destination logs `read-back of
  database …: N table(s), M of them split into block ranges, R read(s) over C
  connection(s)`.
- **s3 destination: the read-back no longer waits for the listing.** The
  key-set listing of the restored prefix runs concurrently with the object
  read-back (it used to run first, 40 s to 2 min per segment at 0 B/s on a
  large bucket). The listing's verdict is checked first; certification still
  needs both.
- **s3 destination: `--overwrite` reuses the preflight listing.** The stale
  keys to delete are taken from the listing the preflight made of the same
  key range, instead of listing the range a second time; a key that appears
  in between still fails the read-back's exact key-set check.
- e2e: `postgres_matrix.sh` checks both time lines (TIME-SPLIT) and runs the
  destination with a one-block read-back range, so on PostgreSQL 14+ every
  multi-block fixture table is read back in parts and merged
  (READBACK-SPLIT). Unit tests for the split and merge, the memory settings,
  the scope reuse and the timing arithmetic.

## 1.7.0

- **s3: a segmented run is cut while the bucket is listed (progressive
  segmentation). Breaking: both peers must be 1.7.0 or later for a bucket
  larger than one plan.** A segmented run used to list the whole bucket to
  lay the run out, then list each segment again to plan and audit it: the
  first byte waited for the full listing, and every segment paid a second
  one. Now one listing runs in the background (`rb-s3/src/progressive.rs`)
  and hands each segment over, with its objects, as soon as it passes the
  segment's last key; the first segment is transferred while the rest of the
  bucket is still being listed. A segment's plan and pre-transfer audit are
  built from those objects, not from a second listing; the next segment is
  taken and its baseline read while the current one is transferred; the
  listing waits on a channel of one segment, so memory stays bounded. The
  cut rules are unchanged (at most 50 000 objects or 64 MiB of plan per
  segment; a bucket that fits one plan is still one format-1 plan). Measured
  with `plan --listing-only` on a 331 464-object Odoo filestore (27 GB,
  remote MinIO, 22 ms): first segment after 17 s instead of after the full
  listing (about 4 minutes), whole plan 1 min 51 s instead of 6 min 55 s.
- **core: plan format 3 and `Source::begin_progressive`.** A progressive
  segment does not know how many follow it: `PlanSegment` gains `last`
  (omitted from the wire when unset), and `count`, `run_items` and
  `run_bytes` are `0` on every segment but the last, which carries them
  (`PROGRESSIVE_PLAN_FORMAT_VERSION`). A 1.2..=1.6 destination refuses the
  first segment at preflight, before writing anything, and the source says
  the run `needs rust-backup 1.7.0 or later on both peers`. New opt-in
  `Source` methods `begin_progressive`, `next_segment` and
  `run_fingerprint_through`; a source that does not implement them is laid
  out up front as before (the filesystem module, for now). The progress line
  shows `[segment k/?]` and totals marked `+` until the last segment.
- **Immutability (cold runs).** The baseline of each S3 segment is the
  listing that cut it, taken before any of its bytes move; the closing audit
  of each segment and the full listing after the last are unchanged. A run
  that fails part-way audits the keys through the last segment it took from
  the listing (`docs/IMMUTABILITY.md`).
- e2e: T-S3-PROGRESSIVE-OLD-PEER runs a 1.7.0 source against the released
  1.6.1 image and checks the refusal; T-S3-SEG and T-S3-LISTING-SEG check the
  progressive cut. Unit: `progressive.rs` (cut rules, fingerprints, order,
  backpressure) and `a_progressive_*` in `segment_test.rs` (order, lookahead,
  mutations, a listing failing mid-run, hot backup, the `k/?` line).

## 1.6.1

- **s3: a listing stays parallel past its first 64 directories.** A level
  with more common prefixes than the 64 levels a listing may run ahead — an
  Odoo filestore's 256 `filestore/xx/` directories, all in one page — left
  the rest to the consumer, which started each only on reaching it: past the
  first 64 directories the listing ran one request at a time. Every pending
  level now starts, in key order, as soon as a started one is consumed
  (`listing.rs`, `start_when_free`); memory stays bounded by the same 64
  levels. Measured on a MinIO serving a filestore of 331 464 objects
  (25 GiB, 22 ms): full listing about 19 minutes → 4, `plan --listing-only`
  more than 25 minutes → 7. It applies to every listing on both sides —
  layout, segment plans, fingerprints, the destination's checks — with or
  without `--listing-only`. The plan and the wire are unchanged.

## 1.6.0

- **s3: `--listing-only` (`listing_only: true`) plans a bucket from the
  listing alone.** Before the plan the source made a `HeadObject`, a
  `GetObjectTagging` and a `GetObjectAcl` per object (64 at a time) — about
  17 minutes per million objects at 50 ms before the destination saw a plan —
  and the closing audit a `HeadObject` per object again. With the option the
  plan, every fingerprint and the closing audit come from `ListObjectsV2`
  (key, size, ETag, storage class, last-modified time). Each object's
  metadata and entity headers are taken from the `GetObject` that reads it and
  travel as an in-stream header ahead of its bytes, covered by the item's
  BLAKE3 (`rb-s3/src/headed.rs`); its tags and ACL are probed alongside that
  read. The destination checks the header against the plan, restores the
  object with it and replays it in the read-back. An object this build cannot
  copy (tags, non-default ACL, SSE-KMS/SSE-C, `Expires`) now stops the run when
  it is reached instead of before the plan. Source-side option; the
  destination follows the plan. A listing-only plan needs a 1.6.0 destination:
  an older one refuses it at preflight. Plans without the option are unchanged.
- **postgres: the source server refuses temporary files itself.** 1.5.3 removed
  the sort that filled a source disk; nothing stopped the next query that
  might spill. Source sessions now start with `work_mem=64MB` (the catalog
  queries are the only ones that sort; at a server's 4 MB a catalog of a few
  thousand tables spilled), and when the role may lower it — a superuser, or
  from PostgreSQL 15 `GRANT SET ON PARAMETER temp_file_limit` — every source
  session sets `temp_file_limit = 0`, so a statement that would write a
  temporary file fails (`temporary file size exceeds temp_file_limit (0kB)`)
  instead of filling the disk. A role without the privilege never sends the
  `SET`; the run logs which case holds and how to grant it (or `ALTER ROLE …
  SET temp_file_limit = 0`). New live test `e2e/postgres_no_temp_files.sh`
  (T-PG-NOTEMP-LARGE): a 256 MiB `bytea` table and a thousand tables under
  `work_mem=64kB`, cold and hot, zero temporary files on the source; the 1.5.2
  sorted `COPY` is stopped in the same setting.
- **e2e: the matrix's NOTEMP row is enforced** (`RB_PG_NOTEMP_MODE` now
  defaults to `strict`). Its remaining spills were the harness's own: the
  external data oracle sorted every table on the source at the server's 4 MB
  `work_mem` (now `PGOPTIONS='-c work_mem=512MB'`), and a fixture's
  `generate_series(1, 100000)` spilled during seeding (the row now counts from
  the end of the seeding). A failing row prints the statement that wrote the
  file.

## 1.5.3

- **postgres: the source never asks for temporary disk space.** Every table was
  streamed `ORDER BY (ROW(cols)::text) COLLATE "C"` so the destination
  read-back could compare bytes. That sort is blocking and spills the whole
  table to the source's `base/pgsql_tmp` — on a table of documents (`bytea`
  rendered as hex text, about twice its size) it filled the source disk after
  ~30 min at 0 B/s and failed with `No space left on device`. Tables now stream
  in heap order (no `ORDER BY`), the first byte leaves at once, and the
  read-back compares an order-independent row commitment (BLAKE3 per binary
  `COPY` tuple, folded by wrapping addition; `rb-postgres/src/rowset.rs`)
  against the one taken from the bytes that arrived.
- **postgres: driver errors say what the server said.** `[Transfer] copy_out:
  db error` now carries severity, SQLSTATE, message, detail and hint.
- **Peers must run the same release:** `catalog_rendering` is now `2`, so a
  1.5.2 peer is refused at preflight instead of failing the read-back after the
  whole transfer.

## 1.5.2

- **mongodb: a collection between 1 GiB and 1 TiB no longer reads as 0 bytes
  in the plan.** A 4.x server spells `collStats.size` in that range as a
  `double`; the source read only `int32`/`int64`, so the plan total, progress
  and ETA left such a collection out and the audit read it with one reader
  instead of splitting it into `_id` ranges. Every document was still copied
  and verified — only the estimate was wrong. No wire or plan format change.

## 1.5.1

- **server: `--udp=false` (`RUST_BACKUP_UDP=false`) now actually forces the
  relay.** The flag was parsed but never read: the server kept brokering UDP
  candidates, so clients with `udp: true` still went direct — bypassing
  `--relay-max-rate`. The server now answers `UdpUnavailable` at once to both
  peers and every channel rides the relay. No wire change; clients of any
  1.x version fall back immediately.

## 1.5.0

- **server: `--relay-max-rate <MB/s>` (`RUST_BACKUP_RELAY_MAX_RATE`)** caps the
  coordination server's total relayed throughput in decimal MB/s (fractions
  allowed, `0` = unlimited). The limit is global — shared by every relayed
  stream, channel and direction — paces reads so peers are backpressured rather
  than buffered, and never applies to the direct UDP/QUIC path.

## 1.4.1

- PostgreSQL destinations can opt in to `matview_count_mismatch: warn` to keep
  successfully refreshed materialized views whose row counts differ from the
  source. Both peers report the deviation; strict mode stays the default.

## 1.4.0 — release (2026-12-12)

MongoDB 9 and PostgreSQL 19 join the supported and tested majors. No option,
wire frame or plan format changes: peers interoperate with 1.3.x in both
directions. The one behaviour change is on a PostgreSQL 19 **source** holding a
`regdatabase` column, which is now refused in analysis instead of being copied
wrong.

### Added

- **mongodb: MongoDB 9 is supported, as a source and as a destination.** The
  module needed no change — it has no upper bound and carries collection options
  and index specifications as the server reports them — and is now proved
  against `mongo:9.0`: the same-major matrix (`9`), the cross-major pairs `4:9`
  and `8:9` (a 9 source is refused by an older destination at preflight, like
  every downgrade), the least-privilege source (`T-IMMUT-MONGO-LP`) and the hot
  backup under writes. The CI matrix runs 4–9 plus `4:9` and `8:9`.
- **postgres: PostgreSQL 19 is supported, as a source and as a destination.**
  The CI matrix runs 10–19 same-major, the cross-major pairs `10:19` and
  `18:19`, and PostGIS on 19 (`19-3.7`) with the pair `18:19`; the hot backup,
  the 2 GiB resident-set test and the introspection test pass on 19 too. New
  matrix rows: `M-PG-TAB-19` (the new 64-bit `oid8` type and its array
  round-trip bit for bit), `M-PG-REF-16`/`M-PG-REF-17` (a `regclass` column and
  a PostgreSQL 19 `regdatabase` column are refused before transfer) and
  `M-PG-EXT-10` (below).

### Fixed

- **postgres: a `regdatabase` column (new in PostgreSQL 19) is refused like
  every other `reg*` column.** Binary `COPY` carries the database's OID, and
  the database of the same name has another one on the destination: the restore
  was certified — the streamed bytes matched — while the column named a
  different database or none. The `reg*` probe now lists the type, arrays
  included; `allow_unsupported_objects` still accepts the partial copy
  explicitly.

### Changed

- **postgres: restoring an older major onto PostgreSQL 19 needs
  `--extension-version default` when the source uses `btree_gist`.** PostgreSQL
  19 ships that extension as 1.9 alone — the scripts of 1.2 to 1.8 are gone —
  so the source's exact version cannot be installed there. Nothing changed in
  this tool: the existing preflight refuses the plan before anything is created
  and names the fix (`extension btree_gist version 1.8 is not available on the
  destination (available: 1.9); install it or pass --extension-version
  default`); with the option the restore is certified and the substitution is
  reported as a deviation. Documented in `docs/modules/POSTGRES.md`, asserted on
  every pair that ends on 19 by `M-PG-EXT-10`.
- **deploy:** the kit and the container examples of the usage guide pin
  `1.4.0`.

## 1.3.6 — release (2026-12-11)

Patch release for PostgreSQL restores that were refused in verify although the
copy was faithful: a `CHECK` constraint or partial index with an `IN` list on a
`varchar` column (every Odoo database), and a cluster accepted on the source
with `allow_unsupported_objects`. No option, wire frame or plan format changes:
peers interoperate with 1.3.x in both directions, and both fixes are on the
destination — it is the side that needs 1.3.6.

### Fixed

- **postgres: a `CHECK` constraint or an index whose text does not survive its
  own round-trip no longer fails the catalog read-back.** `state IN ('a','b')`
  on a `varchar` column is rendered by the source as
  `ARRAY['a'::character varying, 'b'::character varying]::text[]` and, once
  re-created from that text, as `ARRAY['a'::character varying::text, …]` — on
  the same major. Views were already compared through the destination's own
  rendering; constraints and indexes were still compared verbatim, so
  every Odoo database (`calendar_recurrence`, `queue_job`, `stock_move_line`)
  ended a faithful restore with `PostgreSQL catalog read-back differs from the
  source plan`, after the whole load, and the uncertified database was removed.
  A `CHECK`/`EXCLUDE` constraint or index definition that differs is now applied
  to a temporary table with the restored table's columns and rendered by the
  destination; the restored object has to render exactly so. A probe that
  fails, or a rendering that still differs, is refused as before, and the
  report says how the definitions were compared. Matrix rows `M-PG-CON-19` and
  `M-PG-IDX-19`.
- **postgres: the destination's read-back no longer repeats the source's
  refusal of unsupported objects.** `allow_unsupported_objects` is a source
  option, but the read-back ran the same probes under the destination's own
  setting: a cluster the source had accepted (an identifier containing a dot,
  which is copied) failed in verify with `[Verify] re-introspect PostgreSQL
  database …: [Analyze] this build cannot reproduce the following objects`,
  after every row had been loaded, unless the option was repeated on the
  destination. The refusal now belongs to the source's analysis alone.

### Changed

- **deploy:** the kit and the container examples of the usage guide pin
  `1.3.6`.

## 1.3.5 — release (2026-12-11)

Patch release for PostgreSQL restores that failed on an index over an extension
function the source had altered (`unaccent` marked `IMMUTABLE`). No option or
wire frame changes. The PostgreSQL plan gains an optional list of extension
functions: a 1.3.x peer on either side ignores it, and the fix needs 1.3.5 on
both the source and the destination.

### Fixed

- **postgres: a change made to an extension function on the source is
  re-applied on the destination.** `CREATE EXTENSION` installs the packaged
  definition, so `ALTER FUNCTION unaccent(text) IMMUTABLE` on the source — and
  the index over `unaccent(col)` it made legal — ended a restore in post-data
  with `functions in index expression must be marked IMMUTABLE`, after every
  row had been loaded. The plan now lists every plain function an extension
  owns with its volatility, `STRICT`, `SECURITY DEFINER`, `LEAKPROOF`, parallel
  safety, `COST`, `ROWS` and `SET` configuration; the destination compares the
  list with its own catalog right after `CREATE EXTENSION` and issues an
  `ALTER FUNCTION` for each difference, and the catalog read-back checks the
  result. A function whose body was redefined on the source, or that was added
  to the extension by hand, cannot be reproduced and is refused at that point,
  before the data load. Matrix row `M-PG-EXT-09`.

### Changed

- **deploy:** the kit and the container examples of the usage guide pin
  `1.3.5`.

## 1.3.4 — release (2026-12-11)

Patch release for a wrong backend endpoint. Each peer now checks that its own
backend is reachable before the transport opens and fails at once when it is
not, instead of in preflight after the source has analyzed. No option, wire
frame or plan format changes: peers interoperate with 1.3.x in both
directions. One exit code moves: an S3 destination whose bucket is missing
without `create_bucket` now exits `7` (before the transport) instead of `3`
(preflight).

### Changed

- **Both peers check that their backend is reachable before the transport
  opens.** A destination pointed at an endpoint where nothing listened failed
  only in preflight, once the plan had arrived: on a 330 000-object bucket
  that was seven minutes of source listing for `Connection refused`. Source and
  destination now probe their backend right after start (one PostgreSQL or
  MongoDB connection, one S3 request, one `stat` of the filesystem root) and
  fail at once in the `Connect` phase (exit `7`) when it cannot be reached: the
  channel is not registered and the peer is not waited for. An S3 destination
  whose bucket is missing without `create_bucket` fails there too. The probe
  writes nothing and replaces no preflight check. Modules get it through the
  new `Source::probe` / `Destination::probe`, which default to no check.
- **deploy:** the kit and the container examples of the usage guide pin
  `1.3.4`.

## 1.3.3 — release (2026-12-10)

Patch release for the end of a run. A destination that had verified its
restore could fail and roll it back when the source's final close was lost on
the network; it now keeps the certified restore, and the source waits for the
destination before exiting so its close is delivered. No option, wire frame,
plan format or exit code changes: peers interoperate with 1.3.x in both
directions.

### Fixed

- **A verified restore was rolled back when the source's last packet was
  lost.** At the end of a run over the direct QUIC path the source printed
  `BACKUP VERIFIED` and exited the instant it queued its close. Neither the
  stream FIN nor the `CONNECTION_CLOSE` reached the destination before the
  process ended, and there was no process left to resend them over a lossy link.
  The destination already held both proofs (its read-back and the source's
  audit acknowledgement), but it waited for that close and got the QUIC idle
  timeout 10 s later. It then failed with `[Transfer] frame len read:
  connection lost: timed out` and dropped every collection it had restored.
  Reported on a 6 GiB MongoDB 9 run: source `verified`, destination `failed
  during verify` with the four collections removed.
  - The destination is certified once it holds `CompleteAckAck`. A source close
    it does not see afterwards is a warning, not a failure, and no longer
    undoes the restore.
  - The source waits, up to 10 s, for the destination to close in turn before it
    exits, so its own close is delivered (and resent) first. The destination
    closes as soon as it reads the source's close: normally one round trip.
    Measured over the direct path on loopback: both peers exit within 2 ms of
    each other.
  - Peers interoperate with 1.3.x in both directions. Against an older source the
    destination is still exposed to the lost close, but it no longer rolls back.
    Against an older destination the source waits for that destination to exit.

### Changed

- **deploy:** the kit and the container examples of the usage guide pin
  `1.3.3`.

## 1.3.2 — release (2026-12-10)

Patch release for interactive destinations. While the destination's operator
decides at the confirmation prompt, the destination prints nothing over it,
keeps the source waiting for as long as the operator takes, and leaves the
prompt with the reason if the source gives up. The new `decision_progress`
plan field is optional: peers interoperate with 1.3.x, and the operator
wait is unbounded only when both are 1.3.2 or later. No option, plan format
version or exit code changes.

### Fixed

- **A destination waiting for its operator lost the run after ten minutes,
  and then hung.** At the confirmation prompt (`Proceed with restore?`, or the
  destination's name to type for `--overwrite`) the destination had no
  deadline, but the source waited for the decision only
  `RUST_BACKUP_PLAN_TIMEOUT` (600 s) and then failed with `plan exchange timed
  out waiting for destination PlanAck`. The destination never noticed and kept
  its prompt open until interrupted. Its progress line printed every 5 s
  scrolled the prompt away, and it said `preflight: checking the plan against
  the destination` while nothing was being checked. Reported on a hot S3 run
  whose destination ran `--overwrite` without `--confirm-overwrite`.
  - New stage `confirm:` while the prompt is open. The terminal reporter, and
    a session's status block, print nothing over it.
  - The source offers `decision_progress` in its `Plan` (an optional field,
    ignored by older peers). A destination that sees it sends its progress
    line every 2 s until it decides, and each line restarts the source's wait.
    The operator takes as long as they take, the source shows
    `destination: confirm: waiting for the operator …`, and a dead destination
    still times out.
  - The destination reads the control stream while it waits on its operator.
    A source that gives up or dies ends the prompt at once with `the source
    stopped waiting while the plan awaited the operator's decision …` (exit 7),
    with nothing applied.
  - A source whose wait still runs out (a destination before 1.3.2) says why:
    `the destination sent nothing for … s`, and to answer in time or use
    `--yes` / `--confirm-overwrite`.

### Changed

- **deploy:** the kit and the container examples of the usage guide pin
  `1.3.2`.

## 1.3.1 — release (2026-12-10)

Patch release. A source larger than one plan (S3, filesystem) that waits
for its destination now says so — `handshake: run laid out (N segments);
waiting for the destination …` — instead of showing the analysis or audit
stage for up to ten minutes, and a session's board announces its plan as
ready. The MongoDB driver moves to 3.11.0. No option, plan format, wire
format or exit code changes; compatible with 1.3.0 peers.

### Fixed

- **Segmented runs: the wait for the destination looked like analysis.** Once
  a run larger than one plan is laid out, the source waits for the destination
  before it plans the first segment. That wait stayed in the stage that laid
  the run out, so the progress line said `[segment 1/7] analyze: reading the
  source and building the plan` (or `audit:`) for up to ten minutes while
  nothing was being read, and a session's board never printed `ALL SOURCE
  PLANS READY … start the destination now`. The wait is now the handshake it
  is: `[segment 1/7] handshake: run laid out (7 segments); waiting for the
  destination to connect to the channel and open the plan stream of segment
  1/7`, the plan counts as ready, and the log line says to start the
  destination and that `RUST_BACKUP_PLAN_TIMEOUT` (600 s) bounds the wait.
  Checked on every module, cold and hot: PostgreSQL, MongoDB and runs that
  fit one plan already waited as a handshake.

### Changed

- **deploy:** the kit and the container examples of the usage guide pin
  `1.3.1`.
- **deps:** `mongodb` 3.10.2 → 3.11.0, which needs `rustls` 0.23.48. That
  release deprecates the *ring* crypto provider (it has no post-quantum key
  exchange); TLS keeps using it, unchanged, built in one place per crate
  (`rb_transport::transport::crypto_provider`, `rb-postgres`). A provider with
  post-quantum key exchange (aws-lc-rs) needs a C toolchain in every build and
  is left as a separate decision.

## 1.3.0 — release (2026-12-10)

Minor release for sources that stay online. `--hot-backup`, until now
PostgreSQL only, works on every module: MongoDB, S3 and the filesystem
can be backed up while their application keeps writing. The immutability
audit is skipped, and an S3 object or a file replaced, resized or removed
while it is copied is skipped — named, counted by both peers, not in the
copy — instead of failing the run; everything copied is verified as
strictly as in a cold run. A new data frame (`ItemSkipped`) carries the
skip, so a hot run of these modules needs 1.3.0 on both peers; cold runs
are unchanged and interoperate with 1.2.x. No exit code changes.

### Added

- **`--hot-backup` on every module.** It was PostgreSQL only; MongoDB, S3 and
  the filesystem now take it too, on both peers, for a source whose
  application keeps writing (an Odoo filestore, a live bucket). The
  immutability audit is skipped — run and segment fingerprints alike, and
  never run-and-ignored — and the handles stay read-only. What the copy is
  depends on the backend: PostgreSQL keeps its one snapshot per database;
  MongoDB copies each collection as its `_id`-ordered cursor reads it; S3 and
  the filesystem copy each object or file as it is when read, and **skip** one
  replaced, resized or removed since it was planned instead of failing the run
  (S3: `If-Match` `412`, `404`, a body of another size; filesystem: gone,
  another kind of entry, another size at open or while read). A file rewritten
  in place at its size is copied as it reads. Large hot sources are segmented
  like cold ones, each segment planned from a fresh read of its range. A 1:1
  copy still needs the application stopped and a cold run.
- **core: explicit skips.** A new data frame, `ItemSkipped { item_id, reason }`
  (reason bounded to 8 KiB), takes the place of an item's end. The destination
  drops what arrived of the item (S3: aborts the multipart upload and, with
  `--overwrite`, deletes an older copy at the key; filesystem: the active file
  and every hard link to it, in later segments too), leaves it out of the
  read-back and holds every other item to the bytes and BLAKE3 the source
  read. A cold plan refuses the frame, as does a skip of an item already
  finished. Each skip is named on the source (the first 100, then debug
  level), and both verification records count them: `items skipped: N`.
  Exit code `0`.
- **e2e: T-HOT** (`e2e/hot_backup_test.sh`, CI job `hot-backup`): a
  filesystem tree, an S3 bucket and a MongoDB database written for the whole
  segmented run. Both peers exit 0 with one hot-backup commitment, skipped
  items are named and counted (77 files, 26 objects in the local run), every
  restored file or object is a state the source really held, a destination
  without the flag refuses the plan (exit 3), and the same writes under a cold
  run still exit 6.

### Changed

- **Hot-backup headlines** no longer speak of a snapshot, which only
  PostgreSQL has: `BACKUP VERIFIED (hot backup): destination read-back matches
  what the source read; …`, `RESTORE VERIFIED (hot backup): persisted
  destination matches what the online source sent`; the preflight refusal ends
  `pass --hot-backup to the destination to accept a copy of an online source`.
  The `(hot backup)` prefixes that scripts match are unchanged.
- **Compatibility:** a hot plan of MongoDB, S3 or the filesystem needs this
  release on both peers; an older destination refuses it before writing
  anything. Cold runs are unchanged and interoperate with 1.2.x.
- **deploy:** the kit and the container examples of the usage guide pin
  `1.3.0`.
- **e2e:** T-PG-HOT drops HOT-04 (`--hot-backup` on the filesystem module was a
  configuration error; it is now supported).

## 1.2.1 — release (2026-12-10)

Patch release that shortens the wait before the first byte on large S3
buckets. Every S3 listing, on both sides, now runs level by level in
parallel and is reassembled in key order, so fingerprints, segments and
read-backs are unchanged. A network that blocks UDP to the public STUN
servers no longer repeats the same warning every 20 seconds. No option,
plan format, wire format or exit code changes.

### Changed

- **s3: parallel listing.** `ListObjectsV2` is sequential by design (each
  page needs the previous page's token), and on a slow server the listing was
  the longest wait before the first byte — four full listings in a segmented
  run. Every listing, on both sides, now walks the prefix level by level with
  the delimiter `/`, each common prefix listed by a task of its own, up to 32
  requests in flight, and splices the results back in key order, so
  fingerprints, segments and read-backs are unchanged. Measured on a MinIO
  RELEASE.2022-09-17 (single drive, 4 busy vCPUs, 21 ms) serving an Odoo
  filestore of 330 000 objects: full listing 190 s → 119 s, `plan` 807 s →
  532 s; that server is I/O-bound, so the gain is what it allows.
- **deploy:** the kit and the container examples of the usage guide pin
  `1.2.1`.

### Fixed

- **transport:** a network that blocks UDP to the public STUN servers logged
  `STUN reflexive discovery failed` for every server every 20 s for the whole
  run, burying the progress lines. It is now one warning per server, saying it
  is harmless and how to choose or skip STUN; repeats go to debug level.

## 1.2.0 — release (2026-12-10)

Minor release that removes the limit on the number of objects or entries
a run can copy. A filesystem tree or an S3 bucket larger than one plan
(more than 100 000 entries or objects) used to be refused at the plan's
200 000-item ceiling. It is now copied in one run cut into segments. The
commands stay the same and there is no new option. Each segment is planned,
transferred and verified in turn. The source is audited per segment and, as
a whole, before and after the run. A run that fits one plan is unchanged on
the wire and still interoperates with 1.1.x. A segmented run needs 1.2.0 on
both peers; an older destination refuses it before anything is written.
Also fixes `--overwrite` as a non-root user on a destination holding
read-only directories.

### Added

- **core, filesystem, s3: segmented runs — no limit on the number of objects
  or entries.** A filesystem tree or S3 bucket larger than one plan (more than
  100 000 entries or objects) used to be refused at the plan's 200 000-item
  ceiling. It is now copied in one run cut into segments, with the same
  commands and no new option. A metadata-only pass (a tree walk that opens no
  file; an S3 listing with no per-object request) measures the whole source
  and cuts it into contiguous ranges — paths in walk order, keys in key order
  — that cover every possible path or key exactly once. Each segment then runs
  the whole single-run cycle limited to its range: its full fingerprint, plan,
  destination preflight, transfer, read-back and fingerprint again. After the
  last segment the whole source is measured again, so a write anywhere during
  the run — in a segment verified long before, too — fails it with
  `SourceMutated` (exit 6). For the filesystem that pass hashes every entry's
  inode, link count and **ctime**, which the kernel moves on every write and no
  system call sets back: a file rewritten with its size and mtime restored is
  still caught. One confirmation (`--yes`, `--confirm-overwrite`) covers every
  segment; `--overwrite` empties the filesystem root once, before the first
  segment, and cleans each S3 key range in its own segment; progress lines are
  prefixed `[segment k/N]`; both peers end with one `BACKUP VERIFIED` /
  `RESTORE VERIFIED` over the whole run. `plan` prints every segment's plan.
  Segments hold 50 000 items, a measured trade-off between peak memory (a
  peer's memory peaks with the plan it holds) and the pipeline drain at each
  segment boundary. A source of up to 100 000 items still runs as one plan,
  unchanged on the wire. Limits: 10 000 segments (500 million items) per run.
  Hard links always point
  into the same or an earlier segment; directories filled by several segments,
  read-only ones included, get their mode, owner and mtime back after each.
  Measured on one host (NVMe, MinIO in Docker): an S3 bucket of 1 050 000
  objects in 786 s in 21 segments, peak RSS 0.50 GB on the source and 0.68 GB
  on the destination; a tree of 300 000 files (614 MB) in 21.8 s in 7
  segments, 0.34 GB per peer. 1.1.0 refused both.
- **core:** `Source::segment_layout`, `run_fingerprint`,
  `segment_fingerprint`, `analyze_segment` and
  `Destination::accepts_segments` (all with defaults: a module that does not
  implement them runs exactly as before). Plan format 2 carries a
  `PlanSegment`; a single plan is still format 1, byte for byte as before.

### Changed

- **Compatibility:** a source larger than one plan needs 1.2.0 on both peers.
  An older destination refuses the first segment before anything is written,
  and the source names the reason. Every run that fits one plan is unchanged
  on the wire and interoperates with 1.1.x.
- **deploy:** the kit and the container examples of the usage guide pin
  `1.2.0`.

### Fixed

- **filesystem:** `--overwrite` as a non-root user stopped halfway with
  `Permission denied` when the destination held read-only directories — what a
  previous restore of a tree with `0555` directories leaves — after part of the
  root was already deleted. Such directories are now made owner-writable,
  without following symlinks, and removed.

## 1.1.0 — release (2026-12-09)

Minor release that shortens the wait before the first byte on large
sources. The immutability audit, which reads the whole source before and
after every run, now runs on several readers (`--audit-jobs`, default 4)
for PostgreSQL, MongoDB and the filesystem. A huge table, collection or file
is split so that it uses every reader. The analysis reuses what the audit
just read instead of reading the source again. An S3 source walks the bucket
once before the plan instead of twice. The plan and wire formats, the exit
codes and the existing options are unchanged. The new option is additive.
Note the connection cost: a PostgreSQL source opens up to `audit_jobs - 1`
extra connections during the audit.

### Added

- **postgres, mongodb, filesystem:** `--audit-jobs <n>` /
  `RUST_BACKUP_AUDIT_JOBS` / `audit_jobs:` (source, 1..=64, default 4) — the
  number of readers the immutability audit runs at once. The audit reads the
  whole source before the transfer and again after it; on a large source it was
  the longest wait before the first byte, done by one reader.

### Changed

- **postgres:** the immutability audit reads each database's tables over
  `audit_jobs` connections, largest first; from PostgreSQL 14 a table over
  256 MiB is read in `ctid` block ranges (TID range scans), so one huge table
  uses every connection. The commitment is a sum, so the digest is unchanged
  however the rows are split. The analysis reuses the catalog and the row
  counts of the audit it follows instead of introspecting again and running a
  `count(*)` per table — one full read of the cluster fewer per run. Measured on
  a 1.28 GB table (16 cores, cache warm), start to plan ready: 11.5 s with
  1.0.2; 11.4 s with one reader, 4.2 s with 4, 2.5 s with 8. The audit adds at
  most `audit_jobs - 1` connections: the pooled one is its first reader.
- **mongodb:** the immutability audit hashes each document on its own and sums
  the hashes (fingerprint `v2`), so a collection is read in storage order
  instead of walking the `_id` index, by `audit_jobs` parallel reads; a
  collection over 256 MiB is read in `_id` ranges. Capped collections, whose
  order is state, are still hashed in `$natural` order. The analysis reuses the
  audit's catalog. Measured on 2 M documents / 542 MB: 2.2 s to plan ready with
  1.0.2, 0.85 s with 4 readers.
- **filesystem:** the immutability audit hashes file contents on `audit_jobs`
  threads and cuts a file over 256 MiB into segments read in parallel with
  `pread` (fingerprint `v2`). The analysis reuses the audit's walk instead of
  walking the tree again. Measured on 4 GB (one 3 GB file and 2 000 small
  ones) on NVMe, page cache dropped: 3.4 s to plan ready with 1.0.2, 1.4 s with
  4 threads, 1.2 s with 8.
- **s3:** in a run, an object's `GetObjectTagging` and `GetObjectAcl` probes
  are issued together with its `HeadObject` in the pre-run fingerprint pass,
  and the analysis judges the stored outcomes in key order, so the bucket is
  walked once before the plan instead of twice: 30 000 objects behind a 40 ms
  link reach the plan in 21.2 s instead of 40.6 s. The refusal still names the
  first offending key; the post-run fingerprint makes no probes.
- **s3:** the destination read-back reads each object through a buffer sized
  to it instead of a zeroed 1 MiB one, which was a 1 MiB `memset` per `GET` on
  a bucket of small objects.
- **deploy:** the kit and the container examples of the usage guide pin
  `1.1.0`.
- **progress:** the audit stage shows reads done, bytes read against the
  estimate, percentage and rate.

## 1.0.2 — release (2026-12-09)

Patch release for large S3 buckets. A bucket over the 200 000-object
ceiling is now refused in seconds, from the listing alone; 1.0.1 refused it
only after a `HeadObject` per object, which took 38 minutes on a remote
endpoint. Every pass over a bucket is about four times more concurrent, and
small objects are pipelined on both sides, so a bucket of small objects
copies many times faster. The command line, the session file, the exit codes
and the plan and wire formats are unchanged. The ceiling stays at 200 000
objects per run; the usage guide shows how to split a larger bucket by
prefix.

### Changed

- **deploy:** the kit and the container examples of the usage guide pin
  `1.0.2`.

### Fixed

- **s3:** a bucket over the 200 000-object ceiling was refused only after
  200 000 `HeadObject`s: the ceiling was checked page by page between the
  HEADs. On a remote endpoint that was 38 minutes for a run that could never
  start. The source now lists every key first (one request per 1 000), counts
  them, and refuses before the first HEAD: seconds, not minutes. The message
  is unchanged. 200 001 objects behind a 40 ms link: refused after 538 s with
  1.0.1, after 10 s now.
- **s3:** large buckets were slow on every pass. Each latency-bound pass ran
  16 requests at a time, and the transfer itself was one `GetObject` and one
  `PutObject` after another, so a bucket of small objects cost a round-trip
  per object on each side.
  - Every pass now keeps 64 requests in flight: the HEADs, as one stream over
    the whole listing rather than page by page; the tag and ACL probes, issued
    together per object; the stale-key removal of `--overwrite`; the
    read-back.
  - What the headers alone rule out (storage class, SSE mode, `Expires`,
    size) is checked for every object before the first tag or ACL probe.
  - Objects of at most 5 MiB are pipelined. The source reads up to 64 of them
    ahead, at most 64 MiB, while it sends the current one. The destination
    stores up to 64 at once, at most 64 MiB, while it receives the next. The
    wire still carries one item after another in plan order, nothing touches
    disk, and a failure or interrupt aborts the requests in flight.
  - 3 003 objects behind a 40 ms link: 172 s with 1.0.1, 12 s now, both
    verified and identical.
  - The source's HEAD and tag/ACL passes log their progress every 10 000
    objects, so a long analysis or audit no longer looks like a hang.

### Documentation

- **usage:** `06-s3.md` documents the per-run ceiling, how to back a larger
  bucket up in several runs (one prefix per target, a session file per side,
  and the check that the prefixes cover every key), and what a large bucket
  costs. `08-plan.md` points to it.

## 1.0.1 — release (2026-12-09)

Patch release. Configuration mistakes now exit `2`, as the usage guide always
said; six of them exited `1`. A script that tested for `1` on those errors must
test for `2`. Nothing else changes for the command line, the session file or
the peers. The release also moves serde off a yanked version and corrects the
usage guide where it disagreed with the program.

### Changed

- **dependencies:** `serde`, `serde_core` and `serde_derive` 1.0.230.
  - 1.0.0 was built with 1.0.229, which was yanked an hour before the release
    with no advisory and no message. `cargo audit --deny warnings` then
    failed the security check.
  - 1.0.230 only aligns serde's declared `rust-version` with serde_derive's
    and drops `#[automatically_derived]` from inherent impls. Neither changes
    what rust-backup does, and the 1.0.0 binaries are unaffected.
- **deploy:** the kit and the container examples of the usage guide pin
  `1.0.1`.

### Fixed

- **cli:** six configuration mistakes exited `1`, the code of an unclassified
  failure, while the usage guide promises `2`. Scripts could not tell a typo
  from a crash. They now exit `2` and print `configuration error: …` like
  every other configuration error:
  - `--channel is required`;
  - `--secret and --secret-file are mutually exclusive`, on clients and on the
    server;
  - a secret file that is empty or cannot be read;
  - `carriers=N is outside the supported range 1..=32`;
  - a `server:` section in a `run --config` file.

  `--to is required` already exited `2`, because the exit-code fallback
  matched its wording.

### Docs

- **usage guide (`docs/usage/`):** checked page by page against the code and
  the binary. Corrected:
  - `rust-backup run --config` reads its targets **only from the file**. The
    guide said environment variables override it; with `run` they are
    ignored.
  - An interrupted run (`SIGINT`/`SIGTERM`) ends without the source's second
    fingerprint, so it certifies nothing. The guide said interrupted runs
    were audited too.
  - Without `--yes`, a closed stdin (cron, systemd, `docker run` without `-i`)
    rejects the plan with exit `4`. The guide said the run waited for the
    timeout.
  - The filesystem source needs ownership of the tree or root since
    `O_NOATIME` is enforced. The container examples now run it as root with
    `DAC_READ_SEARCH` and `FOWNER`, and mount the data at its host path.
  - The filesystem walk crosses mount points below the root.
  - The S3 source also needs `s3:GetObjectTagging` (and `s3:GetObjectAcl` on
    AWS). The destination needs `GetObject` and `GetBucketPolicy`.
  - `--max-conns` also bounds relayed substreams, one per carrier, and drops
    those over the limit. Sizing now counts them.
  - PostgreSQL view options are copied. The refusal list names the frequent
    classes and points to the full one.
  - The "source role can write" warning does not see group grants,
    `pg_write_all_data` or `PUBLIC`.
  - A backend that is unreachable or refuses the credentials exits `7`, also
    in `plan`.
  - An empty environment variable counts as set.
  - Notes about 0.0.x releases were removed.

## 1.0.0 — release (2026-12-08)

First stable release. From here on the version follows semantic versioning:
an incompatible change to the command line, the environment variables, the
session file, the exit codes, or the plan and wire format between peers
bumps the major version. Nothing changes incompatibly since 0.3.0. Still run
the same release on both peers.

### Added

- **deploy:** a Docker Compose kit with one compose file per host:
  `deploy/server/` for the coordinator, and `deploy/source/` and
  `deploy/destination/` for the four modules, one service and one channel
  each.
  - Settings come from `*.example` templates: `.env` for the compose, and one
    env file per module with rust-backup's own variables, where unset means
    commented out.
  - Clients use the host network.
  - The filesystem root is mounted at its host path, so the plan and the
    overwrite confirmation name the real directory.
  - Every container has a read-only root filesystem, drops all capabilities
    and sets `no-new-privileges`. The filesystem services run as root with
    only the capabilities a faithful copy uses, each one shown to be needed
    by removing it: `DAC_READ_SEARCH` and `FOWNER` on the source; `CHOWN`,
    `DAC_OVERRIDE`, `FOWNER`, `FSETID` and `MKNOD` on the destination.
  - Guide in `deploy/README.md`.

### Changed

- **container image:** a `v*` tag publishes the image under its version
  (`1.0.0`, `1.0`, `v1.0.0`) besides `sha-<commit>`. No version tag had
  reached the registry before, so an image could be pinned only by commit.
  `latest` remains the `main` branch.

### Fixed

- **postgres (destination):** restoring a `serial` column of a table owned by
  a role other than the restoring admin always failed after the data load,
  in post-data, with `sequence must have same owner as table it is linked
  to`. The sequence's owner and its `OWNED BY` link were applied before the
  table's owner; they now follow it. This is the usual shape of an
  application schema; 0.3.0 and 0.2.1 fail the same way. New matrix row
  `M-PG-SEQ-08`.

### Docs

- **TLS:** clients trust only the public certificate authorities built into
  the binary (the Mozilla bundle of `webpki-roots`), not the system store. A
  coordinator therefore needs a certificate from a public CA. The usage guide
  used to say "system CAs".
- **postgres:** the minimal case copies one database. A whole-cluster copy
  carries the `postgres` database, which exists on every server, so it is
  restored with a confirmed `--overwrite`; without one, preflight refuses it.
- **release:** the README describes the release the workflows actually run.
  `fast-release.yml` publishes the GitHub Release from a `v*` tag; the README
  had credited `release.yml`, which no tag runs. `main` is fast-forwarded to
  `dev` before tagging.

## 0.3.0 — release (2026-12-08)

Minor release: two changes are not backward compatible.
**Upgrade both peers together.** A PostgreSQL source of this release renders
every catalog definition schema-qualified (see *Security*), and a destination
verifies against that rendering: a plan from an older source is refused at
preflight (`catalog_rendering`), and an older destination would fail the
read-back of a newer plan. **Automation that restores with `--overwrite` must
add `--confirm-overwrite <destination>`** (see *Changed*).

### Changed

- **destination (all modules):** `--overwrite` is confirmed by naming the
  destination it replaces, and `--yes` / `auto_accept` no longer confirm it.
  After preflight the destination shows what it is about to overwrite —
  module, server/bucket/root, account, and what overwriting does on that
  backend — next to the source the plan comes from and what preflight found,
  and the operator types the destination's name back: `host:port`
  (PostgreSQL, MongoDB), the bucket (S3), the root as configured (filesystem).
  Unattended runs pass it ahead with `--confirm-overwrite <name>`
  (`RUST_BACKUP_CONFIRM_OVERWRITE`, `confirm_overwrite:` in a session target).
  A name that does not match, or no name and no terminal, stops the run with
  exit `2` before the transport opens and before anything is touched; a typed
  answer that is not the name rejects the plan (exit `4`, `the overwrite was
  not confirmed` on both peers). A destination whose parameters point at the
  wrong cluster — or at the source — is caught there instead of after the drop.
  Modules describe their target through the new
  `Destination::overwrite_target` (default: nothing to confirm); library
  callers use `session::run_destination_reviewed`, and the older
  `run_destination` / `run_destination_with_accept`, which cannot show the
  target, refuse every overwrite.
- **postgres:** a guard refusal names its reason —
  `I-IMMUT guard refused a statement on the source (LOWER( is outside the
  function allowlist): …`.

### Security

- **postgres (source):** code planted in the source database by its owner no
  longer runs inside the backup's read-only session, where it could turn the
  session read-write with `set_config` (reproduced on PostgreSQL 16 with a role
  holding only `pg_read_all_data`). The session pins
  `search_path=pg_catalog,pg_temp` in its startup options, which outrank
  `ALTER DATABASE/ROLE … SET` — a `public.md5` shadowing the built-in through
  the database's `search_path` used to run for every row of the fingerprint;
  rows are hashed as `md5(ROW(t.*)::text)`, which no user-defined cast of the
  table's row type can intercept; and `row_security=off`, so a table whose
  row-level-security policy applies to the backup role fails the run instead of
  evaluating the policy (the owner's code) and silently copying a subset.
  Such tables need a role that bypasses RLS (owner, superuser, `BYPASSRLS`).
  Side effect: definitions are rendered schema-qualified (`public.t`).
- **postgres (source):** the statement guard checks functions against an
  **allowlist** of the 28 the source calls, instead of a deny list that let
  `set_config`, `pg_notify`, `lo_from_bytea` / `lo_put`, advisory locks,
  `pg_stat_reset` and `pg_create_logical_replication_slot` through — most of
  which a read-only transaction does not stop. `SET`, `RESET`, `ANALYZE`,
  `LISTEN`, `NOTIFY`, `DISCARD`, `SHARE` (row locks) and others joined the
  statement deny list; sessions pin `standard_conforming_strings=on`, which the
  guard's literal parsing assumes. A census test feeds every SQL statement of
  the source modules through the guard. An extension configuration table whose
  registered condition calls a function outside the allowlist is now refused,
  naming the function.
- **postgres (destination):** the read-back's row counts call
  `pg_catalog.count` and view definitions are re-rendered under a pinned
  `search_path`, so code planted in a restored database does not run as the
  destination admin either.
- **filesystem (source):** the walk lists directories through a descriptor
  opened with `O_NOATIME` (and `O_NOFOLLOW` below the root). Listing is a read:
  each of the three walks of a run used to move the access time of every
  directory of the source tree. A directory the process may not open that way
  is refused like such a file, unless `--allow-atime-updates`. Symlink access
  times still move (`readlink` has no `O_NOATIME`), and NFS ignores the flag:
  both are documented limits.
- **dependencies:** `serde_json` 1.0.157 (RUSTSEC-2026-0649, -0650, -0659),
  `url` 2.5.9 (RUSTSEC-2026-0592) and `pin-project-lite` 0.2.19 (0.2.17 was
  yanked).

### Tests

- **e2e:** `rb_atime_manifest` was blind — it listed directories to find them,
  moving the atimes it measured, and under `relatime` a read shortly after the
  fixture was written left no trace. `rb_atime_prepare` now lists once and ages
  every atime three days back, and the manifest only `lstat`s; the filesystem
  matrix gains `M-FS-32/root-pass` and the `--overwrite` confirmation rows; the
  PostgreSQL matrix gains T-IMMUT-PG-HIJACK and T-IMMUT-PG-RLS.

### Docs

- PostgreSQL: the source's temporary-file spill for the sorted data stream is
  sized, with `temp_tablespaces` / `temp_file_limit` as the controls.

## 0.2.1 — release (2026-11-20)

- **postgres:** the foreign-data probe reads the `pg_user_mappings` view
  instead of the `pg_user_mapping` table, which a non-superuser cannot read
  before PostgreSQL 14: a least-privilege source on 10..=13 failed at Analyze.
- **deps:** `mongodb` 3.10.2.
- **tests:** `tree_passes_leave_the_runtime_free` no longer depends on how fast
  the pass runs.

## 0.2.0 — release (2026-11-20)

Minor release because the direct-path authentication changed on the wire: a
0.2.0 peer and an older one no longer authenticate each other's direct QUIC
connection and run over the relay with each other. The plan format is
unchanged. Upgrade both peers (and the coordination server, for the patient
direct setup) together.

### Fixed

- **session:** a destination preflight that cannot run (backend unreachable,
  listing denied…) now reaches the source as a plan rejection carrying the
  reason. The destination used to drop the stream, and the source reported a
  bare transport failure.
- **s3:** a bucket over the 200 000-object ceiling is refused while it is
  listed, not after one `HeadObject` per key of the whole bucket.
- **s3:** an object body interrupted mid-stream (source read or destination
  read-back) is resumed with `Range` + `If-Match`, up to three times per
  object, instead of failing the run.
- **s3:** preflight refuses target keys S3 cannot store (`target-key-names`:
  empty, or over 1024 bytes) instead of failing on them mid-restore.
- **s3:** a multipart item that sends more bytes than it declared is aborted at
  the first excess chunk, not at the end of the item.

- **postgres:** a procedure is owned, commented and granted with the
  `PROCEDURE` keyword. `ALTER FUNCTION … OWNER TO` on a procedure made every
  restore of a database holding one fail during apply.
- **postgres:** database and role comments (`COMMENT ON DATABASE`/`ROLE`) and
  function/procedure comments are restored. They were captured and compared but
  never applied, so a commented database — including the stock `postgres`
  database — could not pass verification.
- **postgres:** cleanup after a failed `--overwrite` restore no longer connects
  to a database it is about to drop.
- **postgres:** analysis now refuses 22 more object classes and properties that
  were silently dropped from a restore still reported as verified: extended
  statistics, column `STORAGE`/`STATISTICS`/`COMPRESSION`/`n_distinct`
  overrides, `REPLICA IDENTITY`, `CLUSTER ON`, `toast.*` storage parameters,
  non-heap table access methods, view column defaults, view and materialized
  view column comments, disabled constraint triggers, casts, operators,
  operator classes and families, text search objects, conversions, foreign-data
  wrappers/servers/user mappings, non-extension languages, access methods,
  transforms and security labels. `allow_unsupported_objects=true` still
  accepts the partial copy.
- **mongodb:** a capped collection is read in `$natural` order, so its
  insertion order — which decides what it evicts next — is reproduced. Both
  peers must run this version for capped collections whose `_id` order differs
  from their insertion order.
- **filesystem:** a directory's `st_size` is no longer part of the read-back;
  it failed correct restores between different file systems.
- **filesystem:** the destination flushes the restored file system before
  reporting success, and refuses a plan whose stream items are not exactly its
  regular-file entries.
- **session:** verification mismatches reach the source as the abort reason,
  and `run --config` validates every target's module and `hot_backup` support
  before the first target starts.
- **cli:** the confirmation prompt renders the plan summary with control
  characters escaped.
- **transport:** the server bounds the TLS accept and the control substream
  open with `HANDSHAKE_TIMEOUT`, answers a UDP request it cannot serve with an
  immediate `UdpUnavailable`, and accepts bracketed IPv6 bind and coordinator
  addresses; STUN replies are validated (source, transaction id, deadline).
- **transport:** a source that waited for its destination longer than the 10 s
  broker window no longer always runs over the relay. It keeps its candidate
  offer standing (repeated every 4 s, re-gathered periodically) and the
  coordinator's broker deadline now bounds a side's silence, not its wait.
- **transport:** the direct-path token no longer crosses the (unverified) QUIC
  connection. Each end sends a role-bound HMAC over keying material exported
  from that session, so an on-path host cannot collect and replay it. Peers on
  either side of this change fall back to the relay with each other.
- **session/cli:** `SIGINT`/`SIGTERM` during a restore no longer leave the
  partial databases (postgres) or collections (mongodb) behind: the restore
  unwinds through its own failure path and the process waits for it (30 s, a
  second signal exits at once).
- **mongodb:** the collections a run created are dropped when it fails after
  the load (verification mismatch, lost source), not only when the load fails.
- **mongodb:** index and collection options the driver's typed structs do not
  model (`prepareUnique`…) are carried from the raw catalog and compared on the
  read-back instead of being dropped unnoticed.
- **mongodb:** an index whose options the driver cannot decode (a TTL whose
  `expireAfterSeconds` a legacy shell stored as a double) keeps its name and
  options; it used to be recreated as a plain index and reported verified.
  Whole catalog numbers are compared by value, not BSON type.
- **mongodb:** TTL indexes are built after the data read-back, so the
  destination's TTL monitor cannot delete expired documents before they are
  verified.
- **postgres:** every connection attempt is bounded (30 s); a server that
  accepts the socket and never answers used to hang the run.
- **postgres:** `sslmode=prefer` (the default) and `allow` negotiate TLS as in
  libpq. Both used to connect in plaintext unconditionally.
- **cli:** confirmation prompts of parallel `run --config` targets are asked
  one at a time; they used to interleave on the terminal, so an answer could
  approve a plan other than the one last displayed.

### Changed

- **s3:** on an existing destination bucket, a bucket policy that differs from
  the source's is replaced only with `--overwrite` (preflight `bucket-policy`);
  it used to be replaced unconditionally, even by a prefix-scoped restore. A
  destination that cannot read or hold a policy is refused at preflight.

## 0.1.3 — release

Test-harness fix: `e2e/postgres_matrix.sh` no longer starts a transfer's
coordination server while the previous one may still hold the fixed control
port, and waits until the new server is listening. Removes an intermittent
`unexpected registration response: None` in the PostgreSQL matrix. No code
changes to the binary.

## 0.1.2 — release

Dependency refresh: `mongodb` 3.9.1 → 3.10.0 and the lockfile brought up to
date (transitive crates only, no code changes). No plan or wire changes.

## 0.1.1 — release (2026-10-21)

A full review of every module, S3 and MongoDB first. It closes two ways a
peer or a local user could make a restore write or read outside its scope, a
PostgreSQL privilege-widening loss, an S3 plan ceiling far below the documented
one and a MongoDB verify that failed correct restores; makes the S3, MongoDB and
filesystem data paths markedly faster; and refreshes the toolchain and every
dependency. Plans stay wire-compatible with 0.1.0 in both directions, but run
**both peers on 0.1.1**: an older destination ignores the new PostgreSQL grant
options and per-role database settings, and an older filesystem source keeps the
symlink-following read.

### Security

- **Fixed: a MongoDB plan item could write into any destination namespace.**
  The destination routed each item's documents by its `meta`
  (`database`/`collection`), but only the plan's catalog went through the
  namespace guard, the existence check and the cleanup set. A peer could send a
  clean catalog and point an item at `admin.system.users`, or at a collection
  the destination already held, without `--overwrite`. Preflight now fails a
  `plan_items` check unless every item names a namespace the catalog declares,
  each catalog collection is fed by exactly one item, and nothing else is in the
  plan; apply and verify re-check it before acting. Source-built plans of every
  version satisfy it.
- **Fixed: a filesystem source could stream a file from outside its root.** The
  source opened each planned file as `root/path`, which follows every symlink
  on the path. A directory swapped for a link (`a -> /root`) between the walk
  and the read — by anyone able to rename inside the source tree — streamed the
  link's target to the destination, and the closing fingerprint only reported
  the drift after the bytes had left. Every component below the root is now
  opened with `O_NOFOLLOW` from the one before it, and the file must still be a
  regular file; a swapped-in symlink or directory link fails the run naming the
  path. The fingerprint reads through the same opener.

### Filesystem

- **Fixed: a FIFO put in place of a planned file hung the source forever.** A
  plain `open` of a FIFO waits for a writer. Files are now opened with
  `O_NONBLOCK` and refused unless they are still regular files.
- **Fixed: a file that grew while streaming was read to its new end before the
  run failed.** It is now refused at the first byte past its planned size
  (`source file grew while streaming`).
- **Faster, and off the runtime.** Files stream in full 1 MiB wire chunks
  instead of one chunk per 64 KiB read (16x fewer frames, chunk hashes and
  destination writes), read and hashed by one blocking thread that runs at most
  four chunks ahead of the sink with recycled buffers. A slow source filesystem
  no longer stalls a runtime worker, and the transport heartbeats with it.
  Backpressure is unchanged: a full transport window stops the reader. The
  fingerprint reuses one 1 MiB buffer instead of allocating per read, and the
  plan payload is no longer cloned before it is decoded.
- Read errors name the file and the caller's phase.

### PostgreSQL

- **Fixed: PostgreSQL 16 grant options were lost, widening privileges.** Only
  `admin_option` was read, so `GRANT admin TO app WITH INHERIT FALSE, SET FALSE`
  came back as a plain grant, which inherits — and the read-back, comparing the
  same model, agreed. Each grant's `INHERIT` and `SET` options are now captured,
  restored and verified; a grant from an older source is expected back with the
  defaults that keep its meaning.
- **Fixed: `ALTER ROLE … IN DATABASE … SET` was dropped without a word.** Only
  the database-wide row of `pg_db_role_setting` was read; per-role settings
  inside a database are now captured, restored after the database-wide ones and
  verified.
- **Fixed: PostgreSQL 18 refused default-named NOT NULL constraints on long
  names.** The probe for operator-named constraints rebuilt the server's
  default name by cutting `<table>_<column>_not_null` at 63 bytes; the server
  keeps the `_not_null` label and truncates the names instead, so any table and
  column longer than 53 bytes together was refused as "named". The probe now
  follows the server's own rule, checked against it for every length pair.
- The destination's catalog read-back no longer warns that the "source role can
  write to the source" about its own admin account.
- `COPY` out sends each 1 MiB chunk from its buffer instead of copying it into a
  fresh allocation first.
- `PostgresParams` no longer derives `Debug`: the hand-written one redacts the
  password.
- Documented that the plan is SQL — view and function bodies, defaults,
  policies — executed by the destination like `pg_restore` executes a dump, and
  how to pair only with a trusted source (`docs/modules/POSTGRES.md`); and that
  connections scale with the databases copied.

### MongoDB

- **Fixed: a restore into a database holding other collections failed
  verification.** Preflight refuses only a collision, but the read-back
  compared the whole destination database with the plan — an unrelated
  collection counted as a mismatch, and an unrelated view failed the
  re-introspection outright. Only the planned collections are read back now,
  and a mismatch names each collection and what differs (missing, options,
  indexes) instead of `catalog mismatch for database …`.
- **Documents travel as raw BSON.** The source forwarded each document by
  decoding it into a map and re-encoding it, and the destination did the same
  again before inserting — the dominant CPU cost of a run, and a silent loss
  for a document with duplicate field names (the map merged them, and
  verification agreed because both sides merged them the same way). Bytes now
  pass through untouched. Every ordinary document encodes identically to what
  0.1.0 re-encodes (pinned by a test over every BSON type), so mixed-version
  pairs still verify; a duplicate-field document with an older peer now fails
  verification instead of losing a value.
- **Fixed: restore batches were bounded by count only** — up to 1000
  documents of up to 16 MiB each, about 16 GiB of destination memory. A batch
  now closes at 10 000 documents or 8 MiB.
- **Faster restore.** The next batch is received and cut while the previous one
  is inserted, one insert in flight and one batch waiting, so the network and
  the server work at the same time. A failed transfer still waits for the
  insert in flight before cleaning up, and a failed insert stops the reader at
  once.
- **The fingerprint scans each collection once.** It ran `count_documents` and
  then a full scan per collection, twice per run; the count now comes from the
  scan, and each audit opens one connection instead of two.
- The source sends one reused 1 MiB buffer per item instead of allocating a
  chunk per send.
- `--overwrite` no longer drops each collection a second time right before
  creating it: the first pass already dropped them all, and the second could
  only destroy a namespace created since, which the cleanup would then remove
  as if the run had made it. Such a namespace now fails with `NamespaceExists`.
- `MongoDbParams` no longer prints the password or the URI in debug output.

### Session

- **Fixed: a failed run whose immutability audit could not run said nothing
  about it.** The primary error is still what the run exits with, but a `WARN`
  now states that the source is not verified unchanged.
- **Fixed: a source failure could wait up to the payload idle timeout per
  carrier** delivering a best-effort `Abort` to a destination that had stopped
  draining, before the control-plane `Abort` carrying the reason was sent. The
  data-carrier abort now has 5 seconds.
- A read-back that comes up short names a few missing items and the count
  instead of printing both full id lists — megabytes at the item ceiling, past
  what an `Abort` frame carries.
- The plan is serialized from a borrow instead of a clone (an S3 plan at the
  item ceiling is ~100 MB), with byte-identical output. A plan under the item
  ceiling that still outgrows the 128 MiB frame now says so and what to do,
  instead of `frame is N bytes; limit is L`.

### S3

- **Fixed: an S3 plan of ~150 000 objects failed in the handshake.** Every plan
  item carried a second full copy of its object's catalog entry, which nothing
  read; at the 200 000-object ceiling the plan encoded to ~179 MB, past the
  128 MiB plan frame. Items now only name and size the object (~104 MB at the
  ceiling, held under the frame by a test). Older destinations never read the
  item copy, so mixed-version runs are unaffected.
- **Fixed: analysis allocated over a gigabyte for a large bucket.** One
  unstarted ~6 KiB probe future was built per object before 16 of them ran.
  Probes (and the new concurrent read-back) are now created lazily.
- **SSE-S3 is preserved instead of refused.** AWS has encrypted every new
  object with SSE-S3 (`AES256`) since January 2023, so analysis refused every
  modern AWS bucket. The destination now requests `AES256` for each such
  object, and read-back fails a copy that comes back unencrypted. SSE-KMS and
  SSE-C stay refused: their keys are not portable.
- **Fixed: a transient `GetBucketPolicy` failure read as "no policy".** The
  plan then silently lost the policy, or the post-run audit reported a source
  mutation that never happened. Only `NoSuchBucketPolicy` means no policy; a
  403 or a provider without policies still yields none, now with a `WARN`; any
  other failure fails the run.
- **Fixed: a 403 or network error on `HeadBucket` read as "bucket missing".**
  Preflight then promised `create_bucket` a bucket it could never create. Only a
  404 is "missing" now; anything else fails the `bucket` check with its cause.
- **S3 errors name their cause.** The SDK's `Display` prints only `service
  error` / `dispatch failure`; every S3 failure now carries the provider's code
  and message.
- **`GetObject` carries `If-Match` with the planned ETag**, so an object
  replaced after analysis fails at once with `SourceMutated` (exit 6), naming
  the key, instead of after the whole transfer.
- **Faster restores of small objects.** An object of up to 5 MiB is one
  `PutObject` (after its digest matched) instead of a three-request multipart
  upload, and keeps the plain MD5 ETag the source had. Larger objects are cut
  into parts of exactly the part size, without reallocating the part buffer.
- **Faster read-back.** One `GetObject` per object instead of `HeadObject` +
  `GetObject`, 16 objects at a time, at most 16 MiB in flight.
- The source sends full 1 MiB chunks (it forwarded each few-KiB HTTP read as its
  own wire chunk), and the analysis reuses the pre-run fingerprint's listing
  instead of listing and HEAD-ing the bucket a second time.
- `--overwrite` removes stale keys 16 at a time; preflight and read-back list
  at most a few keys plus a count instead of dumping whole key sets.
- `S3Params` no longer prints the secret key in debug output.

### Logging

- **Fixed: module log lines never reached the operator.** The default filter
  listed only `rust_backup`, `rb_core` and `rb_transport`, so every warning and
  error a module logged was dropped — a PostgreSQL or MongoDB cleanup that
  failed after a broken restore, an S3 multipart upload that could not be
  aborted and keeps billed parts behind. Every workspace crate is now in the
  default filter; dependencies stay quiet unless `RUST_LOG` asks.

### End-to-end suite

- **MinIO image moved again.** quay.io now answers `401 UNAUTHORIZED` for
  `minio/minio` and `minio/mc`; the suite uses
  `ghcr.io/coollabsio/minio:RELEASE.2025-10-15T17-29-55Z` pinned by digest
  (`RB_MINIO_IMAGE` in `e2e/lib.sh`, overridable with
  `RUST_BACKUP_MINIO_IMAGE`), which ships `mc` too.
- The MinIO test now runs both servers with SSE-S3 enabled and checks that an
  encrypted source object is restored encrypted.
- **MongoDB 8 runs again on Linux 6.19 and newer.** GitHub's `ubuntu-24.04`
  runners moved to Linux 7.0, where every MongoDB 8 image refuses to start
  (SERVER-121912), so the `8` and `4:8` jobs had stopped exercising MongoDB 8.
  `e2e/mongodb_matrix.sh` now restarts a refused container once with
  `GLIBC_TUNABLES=glibc.pthread.rseq=1`: glibc keeps rseq, the server's
  allocator runs without per-CPU caches, and mongod's own startup guard accepts
  that. It prints a `NOTE` when it does, and still reports a `SKIP` if that
  second start fails too.

### Dependencies and toolchain

- **yamux 0.14.1** (from 0.13.10). 0.13 parked both halves of a split stream
  on one command-channel handle with a single waker slot, so the half polled
  last could swallow the other's wake-up and stall a writer
  (libp2p/rust-yamux#232). The control stream is split across two tasks; 0.14.1
  gives each half its own handle.
- **serde_norway 0.9.42 replaces serde_yaml 0.9** for `run --config`. serde_yaml
  is deprecated and pulls the unmaintained `unsafe-libyaml`
  (RUSTSEC-2024-0449), which failed `cargo audit --deny warnings`. serde_norway
  is the maintained fork with the same YAML semantics: every shipped example,
  every YAML block in the docs and 37 scalar edge cases (`yes`/`no`, `017`,
  `1_000`, `.inf`, merge keys, duplicate keys, multi-document input) parse to
  the same values as before.
- nix 0.31 (owned file descriptors: a reader closes its descriptor on drop
  instead of by hand), hmac 0.13, sha2 0.11, thiserror 2, dashmap 6,
  tokio-postgres-rustls 0.14, and a lockfile refresh that clears the open
  quinn-proto, rustls, rustls-webpki and webpki-roots advisories.
- Builds clean on Rust 1.99 (`AtomicUsize::fetch_update` → `try_update`).

## 0.1.0 — release (2026-09-23)

The first official release, and the first one staged on real hosts. It
carries everything from the 0.0.x prereleases below, unchanged since 0.0.19:

- four modules — PostgreSQL (10..=18, cluster fidelity, `--hot-backup`),
  MongoDB (4..=8), POSIX filesystem, S3/MinIO — all on pure-Rust drivers;
- the source is never altered (fingerprint audit before and after every run,
  or one read-only snapshot with `--hot-backup`), nothing is staged to disk,
  and every run ends with a read-back of the destination against the source;
- relay and direct UDP/QUIC transport with automatic fallback, including when
  STUN is unreachable;
- `run --config` sessions with parallel targets, a per-target session status
  and the "every source plan is ready" line on the source side.

## 0.0.19 — prerelease (2026-09-23)

### A large filesystem source no longer loses its channel

- **Fixed: a filesystem source over a large tree was dropped by the
  coordinator.** Its audit (whole-tree hash) and analysis ran synchronously on
  an async worker for minutes. The transport heartbeat queued behind them, the
  coordinator reaped the silent registration after 60 s (`control substream
  silent past deadline; reaping channel id=fiera-fs`), and the destination
  then waited ten minutes for a source it could no longer see. Tree walks,
  hashing, preflight, `--overwrite` clearing, directory and metadata passes and
  the verify scan now run on the blocking pool.
- **A source whose registration is gone fails at once.** The source used to
  keep printing `handshake` after the coordinator dropped it. It now fails
  with `the coordination server no longer has this source registered (…)`,
  and the lost control stream is logged at `WARN`.
- **Fixed: direct data carriers fell back to the relay after a 10 s stall.**
  The provider took the consumer's losing candidate connection, aborted
  mid-handshake, for the sibling carrier and gave up on it. It now skips such
  connections, so the plan and the data both ride the direct path when it is
  up.
- **The source side of `run` says when every plan is ready.** It logs
  `ALL SOURCE PLANS READY (3/3): start the destination now` once, and every
  minute a `session status` block with each target's state (preparing the
  plan, PLAN READY, running, done, FAILED, queued). A `WARN` names a
  `parallel_targets` too small for every plan to be ready at once.
- The source logs `stream from the destination accepted on the direct path`
  like it does for the relay.

## 0.0.18 — prerelease (2026-09-23)

### A channel that does not pair says where it stopped

- **The source no longer waits forever for the destination.** After its plan
  was ready the source printed `handshake` with no bound; a destination that
  never opened the plan stream left it there indefinitely. It now fails after
  `RUST_BACKUP_PLAN_TIMEOUT` (600 s) with `plan exchange timed out waiting for
  the destination to open the plan stream`.
- **Every pairing step is logged.** The source logs that it is registered on the
  channel, that it waits for the plan stream, that the destination connected and
  that the plan was sent; the destination logs that it waits for the source to
  register, that the source is there and that the plan stream is open. Both say
  whether the stream rides the relay or the direct path. The `connecting` and
  `handshake` progress lines name the current step.
- **A failed target says why on its own last line**:
  `failed during <stage> after <duration>: <reason>`. It used to show only the
  counters. The source's failure line names the stage that failed, not the
  immutability audit that runs afterwards.
- **A multi-target `run` lists every failed target.** It used to print only the
  most severe one, which hid a filesystem target that never paired behind a
  PostgreSQL verify error. The exit code is still the most severe one's.
- Every progress label carries the channel (`filesystem/Source channel=fiera-fs`).
- The coordinator logs at `WARN` why a relayed stream ended (it was `TRACE`).

## 0.0.17 — prerelease (2026-09-23)

### `--overwrite` on the filesystem module

- **`--overwrite` now works for every module.** On the filesystem module it
  was accepted and silently ignored, so a restore onto a non-empty root failed
  preflight (`destination-empty`) although the operator had asked to replace
  it. With the flag the preflight says how many entries will go; after the plan
  is accepted and before the first payload byte every entry under the root is
  deleted. The root directory stays (it may be a mount point), symlinks are
  unlinked and never followed, and a symlinked root, a non-directory root and
  `/` are refused. Without the flag the refusal now says `pass --overwrite`.
- New matrix rows M-FS-OVERWRITE (refused without the flag; restored with it;
  a planted symlink's target survives).

## 0.0.16 — prerelease (2026-09-23)

### A refused plan says why on both peers, and the waiting source says it waits

- **A failed preflight names the failed checks.** A destination restoring onto
  an existing database without `--overwrite` ended with `preflight failed:
  preflight failed`, and the source with `plan rejected: preflight failed`; the
  reason was only in a `WARN` line on the destination. Now the destination
  ends with `preflight failed: database:synclinic: 'synclinic' already exists
  (use --overwrite to replace)` and the source with `plan rejected: destination
  preflight failed: database:synclinic: …`.
- **New stage `handshake:` on the source**, from the finished plan to the
  destination's decision. The source printed `analyze: … 59s in this stage`
  and `failed during analyze` while it was only waiting for the destination to
  connect and check the plan.

## 0.0.15 — prerelease (2026-09-23)

### The waiting source shows what the destination is doing

- **While it waits for the verdict, the source prints the destination's own
  progress line**, for every module: `waiting: payload sent (2 items, 952.72
  MiB), 7s in this stage; destination: verify: reading the restored tables
  back, items 0/2  619.00 MiB/952.72 MiB  (65.0%)  309.59 MiB/s, 3s in this
  stage`. Before, the source only said it was waiting, through minutes of index
  builds and read-back on the other side.
- New control frame `PeerProgress { stage, line }`, sent by the destination
  every 2 seconds on the payload-free control stream, negotiated through a new
  `peer_progress` field in `Plan` and `PlanAck`. A peer from an earlier release
  neither sends nor receives it; the run works as before.

## 0.0.14 — prerelease (2026-09-23)

### Progress lines name the stage and keep moving after the transfer

- **Every progress line starts with the stage the run is in** — `connecting`,
  `audit`, `analyze`, `preflight`, `transfer`, `finalize`, `verify`, `waiting` —
  and ends with the time spent in it. A PostgreSQL restore of 1.03 GiB spent
  1m45s building indexes and constraints and 20 s reading the data back while
  its line stayed at `items 1462/1462  1.03 GiB/1.41 GiB  (73.2%)`, with a rate
  that kept falling; the source side printed the same frozen line.
- **The read-back is now progress:** `verify: … items 384/1462  170.45
  MiB/1.03 GiB  (16.4%)` for every module, after a `comparing the restored
  catalog with the plan` step on PostgreSQL. PostgreSQL's post-data work is
  `finalize: building indexes and constraints, refreshing materialized views,
  step 120/7800`. The source says `waiting: payload sent …` until the
  destination's verdict, and `audit:` while fingerprinting.
- **The rate is the last 5 seconds**, not the average since start; the byte
  total is marked `~` while it is the plan's estimate and replaced by the
  actual total when the transfer ends. The final line reads `done: …  average,
  <duration> in total` or `failed during <stage>: …`.

## 0.0.13 — prerelease (2026-09-23)

### PostgreSQL: views that do not survive their own round-trip restore verified

- **Fix: a same-major restore of Odoo failed `[Verify]` (exit `5`) on its
  report views.** PostgreSQL renders `state IN ('a','b')` on a `varchar` column
  as `ARRAY['a'::character varying, 'b'::character varying]::text[]`, and the
  restored copy — re-created from that very text — as `ARRAY['a'::character
  varying::text, 'b'::character varying::text]`. The read-back compared the
  source text verbatim whenever both servers ran the same major, so the three
  views `purchase_bill_union`, `report_all_channels_sales` and
  `report_stock_quantity` always differed. Every view is now re-rendered on the
  destination through a temporary view before comparing, as cross-major runs
  already did; the comparison stays exact against the destination's rendering.
- New matrix row M-PG-VIEW-10 restores such a view on every major 10..18 and in
  the cross-version pairs.

## 0.0.12 — prerelease (2026-09-23)

### PostgreSQL read-back failures show where the texts differ

- **A long text that differs is reported at its first differing character.**
  The read-back used to print the first 240 characters of each side, so the
  three Odoo report views that failed `[Verify]` (exit `5`) showed two
  identical prefixes. It now prints `differs at character N (lengths source=…
  destination=…)` with about 80 characters of each side around that point.
- **The report says how view definitions were compared.** A `note:` line names
  the mode — verbatim when both servers run the same major, re-rendered through
  a temporary view on the destination across majors — and lists every view
  whose re-render failed with the server's reason, which used to be only a
  `WARN` line in the destination log.

## 0.0.11 — prerelease (2026-09-23)

### `--hot-backup`: copy a PostgreSQL source that stays online

- **New flag `--hot-backup` (`RUST_BACKUP_HOT_BACKUP`, YAML `hot_backup: true`),
  PostgreSQL only, on both peers.** A source whose application keeps writing —
  Odoo's cron jobs, queues and sessions never stop — failed every run with
  `SOURCE-IMMUTABILITY VIOLATION` (exit `6`), because the audit compares the
  whole cluster before and after the copy.
- **The copy is one snapshot, not a relaxed check.** Each source connection
  opens `BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY` before its first read
  and keeps it for the run, as `pg_dump` does, so the catalog, the sequence
  values, the row counts and every `COPY` describe one instant. Without it a
  written source restores children whose parent was never read, sequences
  behind the ids already copied, and row counts the destination rejects — the
  cold run of the new e2e fails its integrity check exactly that way.
- **The immutability audit is skipped, and says so.** The source prints `BACKUP
  VERIFIED (hot backup): destination read-back matches the source snapshot; the
  online source was not audited`, never `source unchanged`. The destination's
  verification is unchanged and exact against the snapshot, and prints `RESTORE
  VERIFIED (hot backup)`.
- **Both operators consent.** The plan is `mode=HotSnapshot`; a destination
  without its own `--hot-backup` fails it at preflight (exit `3`) before writing
  anything, and an older build cannot decode it. On any other module the flag is
  a configuration error (exit `2`).
- Cost, documented in `docs/usage/03-postgres.md`: the snapshot holds back
  vacuum and keeps `ACCESS SHARE` on every table read until the run ends, so DDL
  on them waits for the backup. A whole-cluster run is consistent per database.
- Proved by `e2e/postgres_hot_backup.sh` (CI job `postgres-hot-backup`).

## 0.0.10 — prerelease (2026-09-22)

### Static musl archives: the binary runs on Alpine

- **The release now ships `x86_64-unknown-linux-musl` and
  `aarch64-unknown-linux-musl` archives, statically linked.** The `-linux-gnu`
  archives are linked dynamically against glibc 2.34+, and on Alpine (musl) their
  program interpreter `/lib64/ld-linux-x86-64.so.2` does not exist: bash reports
  `cannot execute: required file not found`, busybox `sh` reports `not found`.
  The musl binary has no interpreter and no shared-library dependency, so it also
  runs on distributions older than glibc 2.34.
- `fast-release.yml` builds the musl targets natively inside `rust:alpine`,
  fails the job if the binary carries an `INTERP` header, and runs `--version`
  in a bare `alpine` container before the archive is published.

## 0.0.9 — prerelease (2026-09-22)

### The plan item ceiling is 200 000, and it is now reachable

- **`MAX_PLAN_ITEMS` raised from 100 000 to 200 000.** One plan item per file,
  collection, object or table, so this is the number of restore units a single
  run can carry.
- **The plan frame got a bound of its own, and that is what made the ceiling
  real.** The plan crosses the wire as ONE frame, and every frame was bounded by
  `FRAME_LIMIT` (16 MiB). A filesystem tree encodes to roughly 210 bytes per
  entry and an S3 bucket to roughly 340 — so the old 100 000-item ceiling was
  already unreachable: a run died somewhere north of 60 000 entries with a
  generic `frame exceeds FRAME_LIMIT`, never naming the item count the operator
  could act on. `wire::PLAN_FRAME_LIMIT` (128 MiB) now bounds the plan frame
  alone, sized at about twice the fattest realistic item shape. Ordinary frames
  keep the 16 MiB bound. The larger read happens exactly once, at a known point
  in the protocol, after both sides are paired.
- **A test ties the two constants together.** `plan_frame_budget_covers_the_item_ceiling`
  builds a plan of `MAX_PLAN_ITEMS` S3-shaped items and fails if it does not fit
  the frame bound — raising one constant without the other is now a red test,
  not a field failure.
- **`rust-backup plan` enforces the ceiling too.** The dry-run's documented
  promise is that it fails exactly as the transfer would; it was printing plans
  a real run would refuse. It now validates the plan bounds before rendering.

### Costs of the higher ceiling

A destination decoding a plan at the new ceiling holds more: the frame buffer
plus the decoded items. For the fattest module (S3, whose item meta carries
etag, storage class and content type) that is roughly 65 MiB of frame at
200 000 items. The bound against a hostile plan moves with it — deliberately,
and confined to the single plan read.

## 0.0.8 — prerelease (2026-09-22)

A review pass over the four modules and the session core. Everything here is a
defect found by reading the code against its own invariants, not a new feature:
three of them abort a healthy run, and the rest are limits the program enforced
without ever telling the operator they existed.

### Runs that failed while working exactly as designed

- **The 30-second idle timeout no longer fights the backpressure invariant.**
  Every payload write rides the substream's flow-control window, and
  I-BANDWIDTH says a slow destination MUST stall it — the destination stops
  reading while it applies what it already holds. One S3 `upload_part` of a
  whole multipart part, one MongoDB `insert_many` batch, one PostgreSQL `COPY`
  flush waiting on a lock, and the window stayed full past 30 s: the run died
  with `write idle timeout` for doing what the design requires. A 500 MiB S3
  part over a 100 Mbit/s uplink needs ~42 s of it. Payload I/O now uses a
  separate 600 s bound (`RUST_BACKUP_IO_IDLE_TIMEOUT`), while the handshake
  waits keep the short one; channel liveness was never resting on this bound
  anyway — the control heartbeat (20 s) and the coordination server's reaper
  (60 s) prove it far sooner.
- **MongoDB source cursors are opened with `noCursorTimeout`.** The cursor
  advances only once the destination has taken the previous chunk, and
  `--max-rate` stalls it further, so a destination slower than the server's
  `cursorTimeoutMillis` (10 minutes by default) used to kill the backup with
  `CursorNotFound` on a source nothing had touched.
- **A root process without `CAP_CHOWN` is no longer told it has it.** The
  filesystem capability probe answered "effective uid 0, therefore yes" without
  reading `/proc/self/status`, so a restore in a `--cap-drop=CHOWN` container
  passed the `ownership` preflight, streamed the whole payload, and only then
  failed with `EPERM` on the first `fchownat` — exactly the outcome that check
  exists to prevent. The uid now survives only as the fallback for a host with
  no readable `/proc`.
- **A file read interrupted by a signal is retried.** `nix`'s `read` surfaces
  `EINTR`, which `std`'s reader handles for you; the filesystem source turned it
  into a failed backup.

### Limits that are now stated instead of discovered

- **The 100 000-item plan ceiling is enforced by the source**, which names it,
  instead of arriving from the peer as a `Connect` failure after the whole
  backend had been fingerprinted, analysed and sent. It is documented in all
  four module guides: an ordinary system root already exceeds it, so the
  filesystem module is for a data tree, not for `/`.
- **S3 preflight prints the destination's real memory peak.** A multipart part
  is assembled whole in memory and its size grows with the object to stay under
  S3's 10 000-part limit — about 524 MiB for an object near the 5 TiB ceiling.
  The `multipart-memory` check states it before the plan is accepted.
- **The source is read three times per run** — fingerprint, transfer,
  fingerprint — and the destination read-back adds a fourth on its own side.
  I-IMMUT requires both audits, including on a failed run; the module guides now
  say so, where only the PostgreSQL one mentioned the cost at all.

### Speed

- **S3 analysis issues its per-object probes 16 at a time.** `HeadObject`,
  `GetObjectTagging` and `GetObjectAcl` per object, plus a re-listing for each of
  the two fingerprints, came to roughly five million *sequential* round-trips for
  a million-object bucket. Every probe is still a read and the plan is
  byte-identical to what the serial loop produced.

### Diagnostics

- **A dying control plane says so.** A failed client heartbeat, a closed control
  substream and a coordination-server send that times out each emit a line
  naming the side that stopped; the only previous evidence was the reaper's
  message 60 s later, which names the symptom (I-OBSERV).

## 0.0.7 — prerelease (2026-09-16)

The hardening plan (`docs/plans/001_plan-Hardening/`), phases 0 to 6: what each
module refuses to approximate, what the destination proves before it reports a
verified copy, and the gates that keep the documentation honest about both.

### PostgreSQL fidelity

- **Extension configuration tables are user data again.** Relations registered
  with `pg_extension_config_dump` are captured and restored as their own plan
  items, loaded over a scope cleared by the extension's own condition. A PostGIS
  cluster's custom `spatial_ref_sys` rows now survive a restore instead of being
  silently replaced by the extension's defaults.
- **An object owned by an extension no longer refuses the cluster.** PostGIS
  defines three rules on `public.geometry_columns`, which made every PostGIS
  cluster unbackupable; `CREATE EXTENSION` recreates them verbatim on the
  destination.
- **A plan item this build cannot restore is refused, at preflight and on the
  apply path**, rather than skipped and then reported as a verified copy.
- **Extension versions are preflighted** against
  `pg_available_extension_versions`, and a version the destination cannot
  install is named along with what it does have. `--extension-version
  <source|default>` (`RUST_BACKUP_EXTENSION_VERSION`, `extension_version:`)
  chooses; under `default` the report carries `deviation: extension <name>
  restored at version <actual> (source <version>)`.
- View and materialized-view relation options are captured and emitted,
  unpopulated materialized views stay unpopulated, comments on constraints and
  indexes round-trip, and the PostgreSQL 18 named-`NOT NULL` probe compares
  against the server's own default name.

### What the destination proves

- **Row counts.** The source counts the rows of every data item and of every
  populated materialized view during Analyze; the destination compares them with
  what `COPY` wrote and `REFRESH` produced, and fails closed on a difference.
- **Constraint state.** `convalidated`, `condeferrable` and `condeferred` are
  captured, restored verbatim and compared; a plan whose constraint state and
  definition text disagree is refused.
- **The proof is printed.** `RESTORE VERIFIED` gained `rows verified: …`,
  `constraints: …` and one `deviation: …` line per declared departure, and the
  same facts leave the module as structured fields.

### Runtime and failure behaviour

- **One pooled read-only connection per database** for every phase of a run: a
  single-database backup now holds one connection where it used to open about
  nine.
- **`lock_timeout=30s` on source sessions and TCP keepalives on both sides.** A
  table held under `ACCESS EXCLUSIVE` now fails the run in 30 s with the
  server's own message instead of stalling it indefinitely.
- **Fingerprint v2** — an order-independent 128-bit commitment per table, folded
  client-side from a streamed `md5(row)`. It replaces the sorted checksum and its
  second `COUNT(*)`: the immutability audit no longer sorts and no longer spills
  to disk.
- **A run that fails after the payload landed cleans up after itself.**
  `Destination::abandon()` (defaulted, so other modules are unchanged) removes
  the databases the run created when read-back fails or the source rejects
  completion.
- Two phase tags were wrong: counting a materialized view's rows and the item
  framing check are Apply, not Verify.

### Source immutability

I-IMMUT stops being a promise the code makes to itself and becomes four
independent layers, each with its own failure mode. `docs/IMMUTABILITY.md` is
the reference — every vector with its guard and the test that proves it, the
fingerprint contract per module, and the least-privilege recipe for each
backend.

- **Types.** The source side of every module holds a read-only wrapper with no
  write call to offer: `ReadOnlyClient` over `tokio_postgres::Client`,
  `ReadOnlyClient`/`ReadOnlyDatabase` over the MongoDB driver (collections are
  named per call, so no `Collection` or raw `Database` escapes), and
  `ReadOnlyS3` over the AWS SDK client.
- **Allowlists.** Where a backend takes a statement or a command as data, the
  text is checked before it is sent — `guard_read_only` for PostgreSQL (literal
  and comment stripping, single statement, head allowlist, deny words and deny
  functions) and an 11-command read list for MongoDB, which also pins
  `readPreference=primary` and `readConcern=local`. The PostgreSQL source role is
  probed once per run, and a role that could write is warned about, never
  refused.
- **A lint in the gates.** `scripts/source_readonly_lint.sh` and its
  `--selftest` run inside `scripts/gates.sh`: a write-shaped call added to a
  source-side file fails the build, and a lint that can no longer detect one
  fails it too.
- **Server-side evidence.** Each module's e2e runs a whole transfer under a
  least-privilege identity and reads the server's own record back —
  `rb_pg_assert_readonly_log` on PostgreSQL 10..18 (both grant recipes),
  `rb_mongo_assert_readonly_log` over a mongod started with `--profile 0
  --slowms 0`, and `rb_minio_assert_readonly_trace` over `mc admin trace`, each
  with a refused write as the counter-proof.
- **The audit survives a panic.** The source pipeline runs inside
  `catch_unwind`, so an unwind takes the same failure path as any other error
  and the source is fingerprinted again before the run reports `SourceMutated`
  or the panic itself.
- **Reading a filesystem source the process does not own moves the files'
  access times**, so `O_NOATIME` + `EPERM` is now a refusal at the first
  fingerprint. `--allow-atime-updates` (`RUST_BACKUP_ALLOW_ATIME_UPDATES`,
  `allow_atime_updates:`) is the explicit opt-in, and it warns once.

### Filesystem

- **Special files are carried, not skipped silently.** FIFOs and character/block
  device nodes become plan entries (`fifo`, `chardev`, `blockdev`, with the
  device number in a new `rdev` field) and are recreated with `mkfifo`/`mknod`;
  mode is applied through `O_PATH|O_NOFOLLOW`, because opening a FIFO blocks and
  opening a device has side effects. A unix socket is refused at Analyze — "a
  unix socket cannot be reproduced". A `special_files` preflight check refuses
  device nodes without root or `CAP_MKNOD` before anything is written, and the
  fingerprint hashes `rdev`, so a changed device number is drift.
- **A deep tree exhausted the process's file descriptors instead of walking.**
  Linux's `DirEntry` holds an `Arc` on the directory stream it came from, so the
  children of one level, kept alive while the walk recursed into them, pinned
  one descriptor per level. A tree deeper than `RLIMIT_NOFILE` failed with
  "Too many open files" — and `MAX_WALK_DEPTH` could never be reached to report
  the refusal it exists for. The walk keeps names now, not entries; the entry's
  type has always come from `symlink_metadata`, so nothing else changes.
- **A symlink can no longer redirect a restore.** Directories are created one
  level at a time behind a `symlink_metadata` check instead of `create_dir_all`,
  which follows a symlink to a directory: a planted symlink is refused in Apply
  and a symlinked destination root in Validate.
- The scope edges are written down where an operator meets them — sparse files
  restored dense, xattrs and POSIX ACLs never captured, sockets refused, devices
  needing a capability — along with the cost of the guarantee: a run reads the
  source tree three times, and that is the evidence behind "source unchanged".

### Test harness

- **A catalogue before the code.** `docs/testing/POSTGRES_MATRIX.md` lists 106
  rows and `docs/testing/FILESYSTEM_MATRIX.md` 32, each with its fixture, the
  outcome it must produce and the oracle that decides it. Neither document
  records execution status: the runners print `PASS`/`FAIL`/`SKIP` per row and
  stay the only source of truth for that.
- **Runners for every row.** The PostgreSQL fidelity matrix runs from fixture
  files with `pg_dump` and catalog oracles, container-log immutability evidence
  and per-case counters; `e2e/filesystem_matrix.sh` runs the filesystem matrix
  twice, as root and as an unprivileged user, plus the refusal, xattr, atime and
  `CAP_MKNOD` rows.
- **New coverage.** `e2e/postgres_large_table.sh` (a 2 GiB table, peak RSS of
  both peers under 256 MiB) with CI job `postgres-large`; CI jobs
  `postgres-postgis` and `postgres-postgis-cross-version`; matrix rows for
  extension configuration tables, missing extension versions, PostGIS,
  `CONN-BUDGET`, row counts and constraint state; fault cases
  `pg-lock-timeout`, `pg-destination-kill`, `pg-concurrent-writer`,
  `pg-plan-rejected` and `pg-row-count-mismatch`.

- **The gate is the CI job again.** `scripts/gates.sh` only *built* the
  relay-only feature set and never built the documentation, while CI's
  `rust-quality` job ran `cargo test --no-default-features` and `cargo doc
  --all-features` under `RUSTDOCFLAGS=-D warnings` as two steps of its own — so
  a green gate could still meet a red CI, which it did, on a public doc comment
  linking to a `pub(crate)` type. Both steps moved into the gate and out of the
  workflow, which now runs `bash scripts/gates.sh` and nothing else.

- **A container was called ready while its entrypoint was still initialising.**
  `rb_pg_start` probed `pg_isready` over the unix socket, and the postgres
  entrypoint keeps a temporary server there — `listen_addresses=''` — while it
  runs `initdb` and `/docker-entrypoint-initdb.d`, then shuts it down and starts
  the real one. The probe answered YES to that server, so the caller connected
  into the restart: "the database system is shutting down", or a fixture that
  never loaded. A PostGIS image spends minutes building its template databases,
  which is why the plain matrices only flaked where the PostGIS ones failed
  outright. Readiness is now a TCP probe plus a `SELECT 1`, which the init-time
  server cannot answer, and `e2e/fault_matrix.sh` probes the same way.
- **`M-FS-32` snapshotted the source access times before reading every file.**
  `rb_tree_digest` opens and hashes each regular file, so taking the atime
  manifest first recorded the digest's own reads as drift the run had caused.
  The order matches every other immutability case now: content digest first,
  atimes last.
- **The `T-FS-OWN` non-root cases ran the source as the unprivileged account
  too.** Their fixture tree is deliberately root-owned — that is what makes the
  exact restore impossible for a non-root destination — so the access-time guard
  added in this release correctly refused the run at Analyze, before the
  destination was reached. Only the destination runs unprivileged now; a
  non-root *source* is proven over a tree that account owns, by
  `e2e/filesystem_matrix.sh`.

### Documentation parity

- **`scripts/docs_parity.sh` fails when the operator guide stops describing the
  program.** It reads `scripts/env_inventory.sh` — the clap help of every command
  surface plus the direct `env::var` reads — and asks what help parity cannot: is
  a flag documented in the chapter that owns it, does the row name the variable
  and the default clap prints, does `10-variabili-ambiente.md` list every
  variable the program reads, and does any document name one it never reads. Its
  `--selftest` removes a variable row and renames a variable cell and asserts
  both are reported.
- **The audit it forced.** One cell was wrong — `--udp` defaults to `true`, not
  "attivo" — and the module, matrix and harness documents were reconciled with
  the code: the S3 read surface corrected to the eight methods `ReadOnlyS3`
  carries, a leftover plan marker removed from `IMMUTABILITY.md`, and the two
  test IDs that resolved to nothing anchored in the scripts that run them.
- The README now answers from itself what each restore needs in privilege, what
  every exit code means, and what PostgreSQL and MongoDB refuse to copy rather
  than approximate.


## 0.0.6 — prerelease (2026-09-16)

### Correctness

- **PostgreSQL: a table that ever dropped a column failed the read-back.** The
  catalog comparison required `pg_attribute.attnum` to match, and PostgreSQL
  never reuses an attnum: a source table that lost four columns numbers its 58th
  live column 62, while a logical restore — which recreates only the live
  columns — numbers the same column 58. A byte-perfect restore of a long-lived
  schema (an upgraded Odoo cluster, for instance) was reported as corrupt:

  ```text
  [Verify] PostgreSQL catalog read-back differs from the source plan:
  $.databases[0].schemas[1].tables[92].columns[57].ordinal source=62 destination=58
  ```

  The gap records the source table's *history*, not its shape. No logical
  restore can rebuild it — only `pg_upgrade`, which keeps the physical files —
  and the check could never have been complete anyway, because a column dropped
  from the end leaves no gap at all. Both sides are now renumbered and the
  comparison enforces the full column *order*, along with names, types,
  nullability, defaults, identity, generation, collation and comments. The limit
  is recorded in `docs/modules/POSTGRES.md`, and `e2e/postgres_matrix.sh` seeds a
  table with dropped columns so a live restore exercises the case.

### Diagnostics

- **A failed catalog read-back now says what to go and look at.** It reported a
  single difference, addressed by position (`tables[92].columns[57]`). It now
  reports every difference it finds, up to 20, each named by the objects it
  belongs to:

  ```text
  [Verify] PostgreSQL catalog read-back differs from the source plan (2 differences):
    - catalog.databases["odoo"].schemas["public"].tables["account_move"].columns["state"].type_name source="varchar" destination="text"
    - catalog.databases["odoo"].schemas["public"].tables["res_partner"].columns["vat"] missing at destination
  ```

  Lists of named objects are matched by name rather than by position, so one
  missing table reports itself instead of shifting every later index and burying
  the real difference. A pure reordering is still a difference, and is reported
  as one.

## 0.0.5 — prerelease (2026-09-16)

Same code as 0.0.4; the first tag published by the fast path.

### CI/CD

- **`fast-release.yml` owns the tag path: binaries only.** It compiles once per
  architecture on a native runner with a cargo cache keyed by `Cargo.lock`,
  smoke-tests the binary, and publishes the archives, their checksums and the
  GitHub release. `release.yml` and `docker.yml` no longer trigger on `v*`, so a
  tag no longer pays for a second binary build, a container validation build, a
  Trivy scan, SBOM or provenance — all of which still run on every branch push.
  The tagged commit has already passed the full gate on `dev`.

## 0.0.4 — prerelease (2026-09-16)

### Correctness

- **PostgreSQL: a commented materialized view aborted the restore.** The
  comment of both relkinds is captured, but it was always replayed as
  `COMMENT ON VIEW`, which PostgreSQL refuses for a materialized view —
  verified against a live PostgreSQL 13:

  ```text
  ERROR:  "mv" is not a view
  ```

  Materialized views now get `COMMENT ON MATERIALIZED VIEW`; plain views are
  unchanged. (`ALTER TABLE … OWNER TO`, used for both, is accepted by
  PostgreSQL for either relkind — checked on the same server.) Covered by a
  unit test on the emitted keyword and by comments on both the plain and the
  materialized seed view in `e2e/postgres_matrix.sh`;
  `e2e/postgres_matrix.sh 13` passes 12/12.

## 0.0.3 — prerelease (2026-09-15)

### Correctness

- **PostgreSQL: a view that depends on a primary key broke the whole restore.**
  Views were created in `pre_data`, before the keys. SQL lets a query select a
  column that is not in its `GROUP BY` when it is functionally dependent on it,
  and PostgreSQL proves that dependency from the primary key alone — so a legal
  source view such as `SELECT t.id, t.state FROM task t GROUP BY t.id` was
  rejected at CREATE time while its table still had no primary key:

  ```text
  [Apply] apply DDL: CREATE VIEW ...: db error: ERROR: column "t.kanban_state"
  must appear in the GROUP BY clause or be used in an aggregate function
  ```

  Reported on a real Odoo cluster (`report_project_task_user`, PostgreSQL 13 →
  13). Views and materialized views are now emitted in `post_data`, after every
  constraint; a materialized view is still created `WITH NO DATA` and refreshed
  once the tables hold their rows. Nothing in the data load needs a view: `COPY`
  targets tables.
  Covered by a unit test on the emitted order and by two new seed views in
  `e2e/postgres_matrix.sh` (plain and materialized) that reproduce the failure
  against a live cluster. `e2e/postgres_matrix.sh 13` passes 12/12 with the fix.

## 0.0.2 — prerelease (2026-09-15)

What `v0.0.1` shipped, plus the three failures that release exposed. Every
workflow on `dev` is green on this tree: CI, end-to-end, container, release and
the security audit.

### Security

- **rustls 0.23.40 → 0.23.45** — RUSTSEC-2026-0285 (published 2026-09-14,
  medium): TLS 1.3 handshake messages accepted across encryption-level
  boundaries. The `v0.0.1` binaries and images link the affected version; use
  `0.0.2` instead.

### CI/CD

- **MinIO images moved.** Docker Hub's `minio/minio` and `minio/mc` now answer
  `pull access denied … repository does not exist`, which broke
  `e2e/s3_minio_test.sh` and the `s3` group of `e2e/fault_matrix.sh`. Both pull
  MinIO's own registry at a pinned release
  (`quay.io/minio/minio:RELEASE.2025-09-07T16-13-09Z`,
  `quay.io/minio/mc:RELEASE.2025-08-13T08-35-41Z`).
- **Action pins carry their exact release.** zizmor (pedantic) went red with no
  change on our side because upstream moved the floating `v4`/`v7` tags:
  `docker/setup-buildx-action` (v4.3.0) and `docker/build-push-action` (v7.3.0)
  no longer matched their comments. Both are bumped to the current release, and
  every pin in every workflow now names the exact version — an exact tag never
  moves, so the finding cannot return on the next upstream re-tag.
- **`ci.yml` no longer runs on `v*` tags.** Making a cache-using workflow
  reachable from a release-triggering event is exactly what zizmor's
  cache-poisoning audit flags, and the commit a tag points at has already passed
  CI on `dev`; `release.yml` and `docker.yml` rebuild from scratch anyway.
- `release.yml` names the repository for `gh` (`GH_REPO`): that job downloads
  artifacts and never checks the repository out, so `gh release create` died
  with `failed to run git: fatal: not a git repository` the first time a tag was
  ever pushed.

## 0.0.1 — first prerelease (2026-09-15)

The tree reviewed on 2026-09-11, cut as a prerelease so the binaries and the
container image can be exercised outside this repository. Pre-1.0: the CLI
surface and the plan wire format may still change.

### Documentation

- **`docs/usage/` is now the single source of truth for operating the program.**
  One page per feature — coordination server, transport, postgres, mongodb,
  filesystem, s3, YAML sessions, the `plan` dry-run, Docker/Compose, environment
  variables, exit codes — each opening with the minimal working invocation and
  then covering every flag, its environment variable, its default and what it
  actually changes. The guide is written in Italian; `README.md` and `USAGE.md`
  point at it.
- `USAGE.md` is now a pointer to those pages instead of a second, divergent flag
  inventory.
- Corrected a command that never existed: the dry-run is `rust-backup plan
  <module> [PARAMS]`, with no `source` positional (`USAGE.md` and `CLAUDE.md`
  both showed `plan <module> source`, which clap rejects with
  `unexpected argument 'source' found`).

### CI/CD

- `scripts/help_parity.sh` now checks the binary's `--help` against
  `docs/usage/*.md` in both directions, and the ghost-flag scan covers the new
  guide as well as `README.md`, `USAGE.md`, `docs/`, `docs/modules/` and
  `e2e/README.md`.
- `release.yml` refuses a tag whose name does not match the crate version, and
  publishes a tag below `1.0.0` (or one carrying a `-suffix`) as a **prerelease**
  instead of as the repository's default download.
- `docker.yml` pins `latest=false` on the metadata action: without it the auto
  flavour would move the `latest` tag onto a prerelease cut from `dev`. `latest`
  keeps meaning `main`, and a `v*` tag publishes `v0.0.1`, `0.0.1`, `0.0` and
  `sha-…`.
- Workspace version set to `0.0.1` to match the tag.

## Unreleased — pre-staging review (2026-09-11)

A full line-level re-review of the tree before staging. Every item below fails
against the previous code and carries a test that proves it.

### Correctness

- **A completed QUIC transfer could be reported as failed.** quinn's
  `CONNECTION_CLOSE(0)` overtakes the stream FIN, so the destination's
  `await_peer_close` saw `connection lost: closed by peer: 0` instead of EOF on
  a transfer that had already verified. A graceful application close with code
  `0` — the code both `DirectConn::close` and a dropped connection handle send —
  now reads as EOF. Nothing else does, so a truncation still fails
  (`rb-transport`).
- **MongoDB `--overwrite` could leave a half-loaded replacement uncleaned.** The
  "already present" snapshot was taken *after* `restore_namespaces` had already
  dropped each target, so an overwritten collection was recorded as pre-existing
  and excluded from rollback. The drops now happen before the snapshot.
- **PostgreSQL: four classes of object were copied away silently.** Analysis now
  refuses logical-replication publications, logical-replication subscriptions,
  event triggers, and any identifier containing a dot (which this build's
  qualified references cannot name unambiguously). Each probe was validated
  against live PostgreSQL 10 and 18, as superuser and as a plain LOGIN role.
- **PostgreSQL: a zero-column inheritance parent streamed its children's rows.**
  `COPY t TO` has no `ONLY` form, and a table with no COPY-able columns took the
  plain-`COPY` path. It now uses `COPY (SELECT FROM ONLY t)`.
- **PostgreSQL: an extension was created before the schema it lives in.**
  `CREATE EXTENSION … WITH SCHEMA gis` now follows the `CREATE SCHEMA`.
- **`Ctrl-C` left the destination's partial item on disk.** `SIGINT`/`SIGTERM`
  are handled: the run aborts through the normal path, the active item is
  removed, nothing prints `VERIFIED`, and the message says the run was
  interrupted. Proven by a new `e2e/fault_matrix.sh` case whose negative control
  (an unhandled `SIGQUIT`) still fails assertion B.
- **A module error wrapped by `plan` or the config loader lost its exit code.**
  Four `map_err(|e| anyhow!("{e}"))` sites threw the typed `BackupError` away,
  so a missing credential exited 1 instead of the documented 2.
- **`--admin=false` could not override `admin: true` in YAML.** The six boolean
  module flags are three-state now (`--flag`, `--flag=false`, absent), and only
  an explicitly given value overlays the config. The value must be attached with
  `=`; the space-separated `--flag false` spelling is rejected so the switch
  cannot swallow the next argument.
- **A watcher task leaked on the destination-verify timeout.** That one exit
  path returned without aborting the spawned completion watcher.
- **A carrier index above `u16::MAX` was truncated on the wire** instead of
  refused at `Connect`.

### Hardening

- `--max-conns` now bounds **the accepted control connections as well as** the
  relayed substreams. The accept loop was unbounded: any peer that could reach
  the port got a task, a yamux session and — after `Register` — a registry entry
  that outlived the handshake. The permit is taken *before* `accept()`, so the
  excess waits in the kernel backlog.
- Restored files and directories are created owner-only (`0600`/`0700`) and
  widened to their recorded mode only once content and ownership are in place;
  there is no longer a window in which a private file is world-readable.
- The filesystem destination refuses two more hostile-plan shapes: a
  non-directory entry that is an ancestor of another entry, and a hardlink that
  names an entry the plan does not declare as a file.
- The control-frame buffer can no longer overshoot `MAX_FRAME_LENGTH` by up to
  1023 bytes before the bound trips; each read is capped by the remaining
  allowance.
- S3 re-checks the catalog size against the plan item's size inside
  `restore_object`, not only at preflight.

### Tests

- The multi-carrier fault bank was fake coverage: `protocol_faults_are_…` bound
  `carriers` and never passed it anywhere, so both passes drove the identical
  single-stream parser and every defensive branch of `MultiStreamChunkSource`
  was untested. There is now a real item-pinned multi-carrier harness, two tests
  for the demux's own defences, one that proves an idle sibling carrier is not
  read while the cursor sits on an item, and a per-case timeout so a stalled
  parser fails instead of wedging CI.
- `e2e/relay_smoke.sh` seeds the large mixed-size fixture (220 bulk entries plus
  the metadata tree) that plan F1.1 and QA criterion 2 ask for; the old
  eight-entry tree never kept four carriers busy at once.
- Suite: 250 tests, 0 ignored (rb-postgres 65, rb-transport 58, rb-core 46,
  rb-mongodb 31, rust-backup 24, rb-filesystem 13, rb-s3 13).

### CI and tooling

- The `aws-s3` e2e job never set `RUST_BACKUP_AWS_E2E=1`, so it printed SKIP and
  reported green — a real-AWS run that never happened.
- `scripts/gates.sh` passes `--locked` to clippy, both builds and the test run.
- `security.yml` derives its tool cache keys from the pinned versions instead of
  repeating them, so bumping a `--version` can no longer restore the old binary
  from cache and skip the install.
- The `postgres-introspection` job gained the cargo cache the other jobs have.
- `scripts/help_parity.sh` scans documents by glob. Its hand-kept list named
  `docs/DEPLOYMENT.md`, which does not exist, and the `[[ -f ]]` guard made that
  silently a no-op.

### Documentation

- The PostgreSQL supported range is stated one way everywhere: major 10 is the
  enforced minimum, there is no upper bound, and the CI matrix covers 10–18.
- Exit code 5 is documented as integrity **or** apply **or** verify (it was
  "integrity/apply" in one place and "integrity/verify" in another), and both
  lists now include 0 and 1.
- New: every environment variable that has no flag (`RUST_LOG`,
  `RUST_BACKUP_PLAN_TIMEOUT`, `RUST_BACKUP_VERIFY_TIMEOUT`,
  `RUST_BACKUP_STUN_SERVERS`, `BORE_PROXY_BUFFER_SIZE`), every variable
  `compose.yml` reads — including that `RUST_BACKUP_CONTROL_PORT` remaps only
  the published host port — and every switch the e2e scripts read.
- `docs/modules/README.md` no longer says "live matrix pending" for modules
  whose matrices are green; the historical V1/V2 plans carry a superseded
  banner; the README documentation index lists every document.
- `CLAUDE.md`: `tokio::io::split` on a `mux::Stream` is safe for read/write
  (yamux 0.13 keeps separate reader/writer waker slots) — what is unsafe is two
  tasks on the same direction.

## 0.1.0 — 2026-09-09

First release. The workspace version, the plan/wire `PLAN_FORMAT_VERSION` and
the QA exit criteria in `docs/plans/RUST_BACKUP_PLAN_V3.md` are all frozen at
this point; `docs/plans/RESUME.md` records the command that proved each phase.

- A failed restore no longer leaves state that could pass for a copy:
  PostgreSQL drops the databases the run created, MongoDB drops the collections
  it created, and both name what they removed. A target the run found already
  present is never touched. The filesystem module already deleted its active
  partial file and S3 already aborted its multipart uploads.
- `e2e/fault_matrix.sh` became the live fault matrix across all four modules —
  source killed mid-transfer, coordination server killed during the plan
  exchange and mid-payload, destination SIGKILLed at 10/50/90 % of the bytes,
  and the destination backend stopped mid-apply — each asserting source
  immutability, the absence of usable partial state, and a truthful error phase.
  It also covers immutability under concurrent load in both directions: writes
  beside the source root are not a false `SourceMutated`, and writes into it
  exit 6. A further case proves the other half of that promise for the faults
  nothing can clean up: a restore into the tree a killed destination left behind
  is refused at preflight rather than merged into.
- `e2e/bandwidth_netem.sh` adds the one-vs-four-carrier proof: identical
  restored trees and no regression on a shaped link, with the measured ratio
  recorded.
- A rejected plan now reliably reaches the source as a plan rejection (exit 4)
  rather than intermittently as a transport failure (exit 7): the destination
  waits, bounded, for its rejection frame to be consumed before exiting instead
  of leaving it buffered in the relay.
- Both peers now log the carrier count they negotiated
  (`negotiated data plane carriers=N separate_data_streams=…`), not only a
  downgrade. `--carriers` is a request, and without the agreed number neither an
  operator nor a test could tell a four-carrier run from a silent fallback to
  one; `e2e/relay_smoke.sh`, `e2e/bandwidth_netem.sh` and `e2e/s3_minio_test.sh`
  now assert it — the last of them proves the per-module cap live by asking for
  four carriers against an S3 destination that permits one.
- The learned direct-peer cache is now bounded in fact as well as in its
  description: 128 entries, expiry swept on insert, least recently learned
  evicted. It stays advisory — an eviction costs a probe, never a connection.
- Dropped `CheckConfig::role`, which the caller set from the direct-path role
  and the connectivity probe never read: both peers run the same symmetric
  exchange. Removed bore's unused registration channel for additional provider
  connections (`PendingCarriers`/`TokenGuard`) along with the parameter that
  threaded it through three handlers — a provider registers once here and every
  carrier is a substream on that one mux.
- `scripts/crate_invariants.sh` asserts `#![forbid(unsafe_code)]` and the
  unwrap/expect/panic denial in every crate root — `rb-core` was missing both,
  so the crate every module depends on sat outside its own lint gate.
- `e2e/mongodb_matrix.sh` reports a host that cannot run a MongoDB major at all
  as a `SKIP` naming the image and the kernel, and exits 77 when nothing ran;
  `e2e/full_matrix.sh` renders 77 as a `SKIP` row with its own counter. Every
  published MongoDB 8 image refuses Linux 6.19 and newer (SERVER-121912), which
  used to surface as an opaque "not ready" failure.
- `scripts/help_parity.sh` now checks both directions, so a flag documented in
  `USAGE.md` that the CLI does not accept fails the gate. That caught
  `--preserve-ownership`, which never existed as a flag.
- Documented that `--overwrite` destroys before it restores and that a restore
  is not atomic, for all three modules that support it.

- Successful completion now requires backend read-back evidence: filesystem,
  PostgreSQL, MongoDB and S3 re-introspect their restorable metadata/catalog and
  reread all persisted payload to reproduce source BLAKE3 commitments. Both
  peers finish at a truthful verified 100%; evidence-free legacy completion is
  rejected. Source immutability audits now cover complete PostgreSQL and MongoDB
  datasets instead of samples.
- Hardened real-service regressions cover PostgreSQL 10–18 and MongoDB 4–8 both
  same-version and cross-version, PostgreSQL 18 NOT NULL catalogs and `public`
  schema defaults, database locale/template0 recreation, empty MongoDB
  collections and indexes, filesystem ownership contracts, and S3 metadata,
  policy, exact key-set, overwrite and multipart cleanup.
- Added pinned GitHub Actions for Rust CI, the complete end-to-end matrix,
  dependency/security analysis, multi-architecture container publication, and
  reproducible Linux release artifacts with checksums and provenance.
- Added a hardened non-root coordination-server image, Compose/TLS deployment
  examples, per-backend session configurations, and complete binary/container
  deployment and end-to-end guidance in the README.
- Removed unused direct dependencies and updated the MongoDB driver to 3.8.
- Added relay end-to-end coverage, TLS control-listener support, secret-file
  input, bounded session accounting, and S3 fidelity preflight checks.
- Multi-carrier transfers now negotiate the safe count on the wire and bind
  relay data streams by explicit carrier identity; filesystem restores are
  plan-ordered and item-pinned without intra-item striping.
- Added an evidence-bearing `VerificationAck` → `CompleteAckAck` →
  `VerificationComplete` handshake: neither peer reports success before
  destination read-back and source immutability proofs are mutually observed,
  on both relay and direct QUIC streams. Destination aborts now interrupt source
  pacing and blocked chunk writes, and truncated carriers/offset gaps are rejected.
- Destination failures now use an `Abort`/`AbortAck` control-plane handshake, so
  relay teardown cannot replace an apply error such as ENOSPC with a generic EOF.
  Progress also emits an initial per-target snapshot synchronously, including for
  transfers that finish before the periodic reporter is first scheduled.
- Interrupted filesystem items remove their partial final-path file. S3 fidelity
  preflight now rejects non-default ACLs and has a credential-gated real-AWS smoke.
- Direct QUIC streams now use an explicit readiness byte, privileged restores
  apply ownership before setuid/setgid mode bits, and current peers negotiate a
  dedicated data stream even at one carrier so destination aborts interrupt
  blocked source writes without concurrently splitting a yamux stream.
- Privileged QA now covers real ext4 ENOSPC and correctly shapes relay egress for
  the 200 MiB netem/backpressure measurement.
- Updated vulnerable dependencies and removed the obsolete `rustls-pemfile` and
  legacy rustls 0.21 dependency path; `cargo audit` is clean.

## Versioning

This project follows semantic versioning. Breaking plan/wire or configuration
changes require a major or minor release and an explicit `PLAN_FORMAT_VERSION`
review; fixes and additive backward-compatible options are patch releases.
