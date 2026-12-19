# MongoDB module

`mongodb` performs a logical MongoDB 4..=9 copy using the Rust driver and BSON
streaming; it never calls `mongodump`.

## Captured and restore order

The plan captures databases, ordinary collections, collection options, index
definitions, document/size estimates, and user/role metadata for visibility and
immutability checks. The size estimate is `collStats.size` (uncompressed data),
read whatever numeric type the server spells it in — a 4.x server sends a size
between 1 GiB and 1 TiB as a `double`. It drives the plan total, progress and
how many `_id` ranges the audit reads in parallel; it never limits what is
copied. Restore creates collections, streams BSON documents in
bounded batches, then creates indexes.

Documents travel **raw**: the source forwards each one exactly as the server
returned it and the destination inserts those bytes, so nothing is decoded and
re-encoded on either side. Besides the CPU it saves, this keeps a document with
duplicate field names intact — decoding into a map merged them and silently
dropped a value, and verification agreed because both sides dropped it the same
way. For every ordinary document the bytes are identical to what older peers
re-encode (a unit test pins this for every BSON type), so a mixed-version pair
still verifies; a duplicate-field document with an older peer fails
verification instead of losing data.

A batch closes at 10 000 documents or 8 MiB, whichever comes first (a single
larger document is a batch of its own). While one batch is being inserted the
next is received and cut, and at most one waits in between, so receiving and
inserting overlap and the destination holds at most three batches plus the
driver's copy of the one in flight — about 32 MiB, or up to 64 MiB with
documents near the 16 MiB limit. A count alone
used to allow 1000 documents of up to 16 MiB each in memory. The insert in
flight always completes or fails before a failed run's cleanup starts: an insert
landing after the cleanup's `drop` would re-create the collection.

## Completion proof

After apply, the destination re-lists the options and indexes of every planned
collection and compares them with the source plan; a mismatch names each
collection and what differs (missing, options, indexes). Only the planned
collections are read: the destination database may hold others — preflight
refuses only a collision — and they, views included, are neither touched nor
counted against the copy. It then reads every BSON
document in deterministic `_id` order and reproduces every item and payload
BLAKE3 commitment. The source also fingerprints all documents before and after
the run. Empty collections, nested documents, arrays, nulls, compound/partial
indexes, abort cleanup and overwrite retries are covered by the live matrices.

## A failed restore removes what it created

A restore creates collections and then fills them, so an interrupted run leaves
collections holding part of the source's documents. Nothing certifies them —
there is no `RESTORE VERIFIED` — but a half-filled collection is
indistinguishable from a small one on inspection.

On any failure the destination therefore drops the collections **this run
created**, named in a `WARN` line, and re-checks the namespace guard first so a
cleanup path can never be the one that drops a `system.*` namespace. A
collection the run found already present is never touched: without
`--overwrite` the run never wrote to it, and with `--overwrite` it was dropped
before the restore began. A cleanup that itself fails is reported as an `ERROR`
naming the namespace; the original failure is what the process exits with.

The same holds for a run that fails *after* the load — a verification
mismatch, a lost source — and for `SIGINT`/`SIGTERM`: an interrupted restore
unwinds through this path before the process exits (a bounded 30 s; a second
signal exits at once and says what may be left).

The live proof is `e2e/fault_matrix.sh mongodb`.

## The plan is treated as hostile input by the destination

Every namespace is re-derived from the received plan, which is peer-controlled.
The destination refuses a system database (`admin`, `local`, `config`), a
`system.*` collection and any name carrying `/ \ . space NUL $ "` — both in
preflight and again immediately before each `createCollection`, so the check
cannot be bypassed through a validate/apply race. Without this a plan naming
`admin.system.users` would, under `--overwrite`, drop every account on the
destination cluster.

The catalog is not the only peer-controlled routing: each plan item's `meta`
names the namespace its documents go to. Preflight's `plan_items` check accepts
the items only when every one names a namespace the catalog declares, each
catalog collection is fed by exactly one item, and the plan holds nothing else;
apply and verify re-check it before acting. Otherwise a clean catalog could
still route documents into `admin.system.users`, or into a collection the
destination already holds without `--overwrite` — past the existence check and
outside the set a failed run cleans up.

Streamed BSON is self-delimiting by a 4-byte length prefix. A prefix below the
minimum document size, a negative one, or one past MongoDB's own 16 MiB document
limit is refused outright rather than treated as "wait for more bytes", which
would buffer a whole item in memory and break I-NOTEMP.

Documents are inserted `ordered(true)`: a capped collection's natural order is
its insertion order, so unordered batching would not reproduce it. For the same
reason the source reads a capped collection in `$natural` order (transfer and
fingerprint alike) and every other collection in `_id` order: sorting a capped
collection by `_id` restored the same documents in a different insertion order,
which changes what the collection evicts next. A destination older than this
change reads its capped collections back in `_id` order and so fails
verification against a newer source whenever the two orders differ; upgrade
both peers together.

## Views, time-series and other non-ordinary namespaces

Only ordinary collections copy. A source carrying a view, a time-series
collection or any other non-`collection` namespace **fails analysis**, naming
each one, instead of silently producing a partial copy that verification would
then certify as a faithful backup. Set `allow_skipped_namespaces: true`
(`-P allow_skipped_namespaces=true`) to accept that partial copy deliberately;
the run then logs a warning listing exactly what it left behind.

Index specs and collection options travel as JSON. BSON binary inside one of
them cannot survive that container with its type intact — `serde_json` renders it
as an array of integers, which MongoDB accepts as a *different* value, and
re-introspection reproduces the same array so verification would agree with the
corruption. Such a spec fails analysis, naming the offending field path.

## Immutability

The source only reads, and the type says so: source-side code holds a
`ReadOnlyClient` and its `ReadOnlyDatabase`, which expose `list_collections`,
`list_collection_names`, `find`, `estimated_document_count`, `list_indexes`
and `run_command` — and nothing else. There is no accessor returning a
`Collection` or a raw `Database`, so a write on the source path does not
compile.

`run_command` is the one call that takes the operation as data, so it is also
guarded: the command's first key must be one of `collStats`,
`listCollections`, `listIndexes`, `usersInfo`, `rolesInfo`, `dbStats`,
`buildInfo`, `connectionStatus`, `hello`, `isMaster` or `ping`. Anything else —
`insert`, `drop`, `createIndexes`, `aggregate` (whatever its pipeline),
`applyOps`, `setProfilingLevel` — is refused with
`I-IMMUT guard refused command <name> on the source`.

The source client also pins `readPreference=primary` and `readConcern=local`,
overriding whatever an operator's URI asked for: the two fingerprint audits that
bracket a run must read the same node under the same visibility rules, or
replication lag on a secondary would be reported as source mutation.

MongoDB has no server-side read-only session switch, so the remaining layer is
the role: use a `read`-only backup user. The run is bracketed by two
fingerprints, and drift ends it as a source mutation. The vector list, the
fingerprint contract and the read-only role recipe are in
[docs/IMMUTABILITY.md](../IMMUTABILITY.md).

## Hot backup (`hot_backup`)

`--hot-backup` on both peers copies a deployment that stays in use. Neither
fingerprint is taken. MongoDB has no snapshot shared across collections, so
each collection is copied as its `_id`-ordered cursor reads it: every document
once, a document written during the run may or may not be in the copy, and
collections are not consistent with each other (as `mongodump` without its
oplog capture). The catalog (collections, indexes, users) is the one read at
analysis. Nothing is skipped; the destination's read-back is as strict as in a
cold run, against what the source sent. A collection dropped or renamed while
its cursor reads it ends the run. The plan is `BackupMode::HotSnapshot`, which a
destination restores only with its own `hot_backup`.

## Best-effort restore (`dangerous_skip_verify`)

`--dangerous-skip-verify` (destination only) restores what the server takes
and records the rest; nothing is read back and nothing the run wrote is
removed (`abandon` never runs, an interrupt drops nothing). The guards still
refuse the plan: `namespaces` (a system namespace), `plan_items` (items that do
not route to the plan's collections) and `collection:<db.coll>` (an existing
collection, unless `--overwrite`). Every other failed check is recorded and the
run goes on.

- A collection the server will not create is recorded (`create collection
  …`); its documents are still sent and land in an implicitly created
  collection, or are refused.
- Inserts stay ordered. A document the server refuses is recorded by its `_id`
  (`document _id=10 into appdb.people: Document failed validation (121)`) and
  the insert resumes after it in the same batch: one bad document costs only
  itself. A batch refused as a whole is recorded as `insert into <ns>`.
- A stream that no longer decodes is recorded as `collection <ns>`; the
  batches already inserted stay and the rest of that collection is discarded.
  A collection that ends in a truncated document keeps its whole documents.
- Each index is built on its own and recorded when it fails; TTL indexes are
  built in `finish_unverified`, after the data, as `verify` would have.

The source is untouched: its audit and read-only role are as in any other run
(`e2e/dangerous_skip_verify.sh mongodb`).

## Privileges

The source needs read access to listed databases/collections and catalog commands
such as `listCollections`; user visibility may require `usersInfo` privileges.
The destination needs permission to create/drop collections and indexes. Use
`--overwrite` (or `overwrite: true` in YAML) only when replacing existing
collections is intended; it is confirmed by naming the deployment's hosts —
`host:port`, or the URI's hosts as `host:port` joined by commas, or the SRV
name — typed at the prompt or given ahead with `--confirm-overwrite`. The
prompt also shows the account and authentication database the connection
uses (with a URI, the URI's own); the password is never part of the name nor
shown. `--yes` never confirms it. The drop happens **before** the first document arrives,
so a failed run does not leave the previous contents behind — restore into a
fresh collection name and switch over if they must survive a failed attempt.

## Limits

- User credentials are not exposed by `usersInfo`; users and roles are therefore
  not recreated.
- **More than 200 000 collections in one run is refused.** One plan item per
  collection, bounded by the plan's item ceiling (`MAX_PLAN_ITEMS`), which is
  what keeps a peer-supplied plan from dictating the destination's allocation.
  The source raises it itself, naming the ceiling, before the plan is sent.
- **Every document is read three times per run**: the fingerprint before, the
  transfer, and the fingerprint after. The fingerprint hashes the full content
  of every collection — a sample could not catch a mutation outside it — and
  I-IMMUT requires it on both sides of the run, including a failed one. (It
  used to add a `count_documents` per collection, a second scan that told it
  nothing the checksum did not.) The destination read-back adds a fourth full
  read on its own side.
- **The fingerprint is read in parallel, in storage order.** A collection's
  commitment is the wrapping sum of the first 128 bits of each raw document's
  BLAKE3: `_id` is unique, so the set of documents is the collection, and the
  sum is the same in whatever order the documents arrive. The audit therefore
  scans each collection in storage order (`$natural`, no `_id` index walk and
  its random fetches), runs `audit_jobs` reads at a time (default 4, each a
  task of its own so hashing uses as many cores), and reads a collection over
  256 MiB in `_id` ranges: split points come from a fixed `$sample` →
  `$project` → `$sort` pipeline, and each range is a `find` hinted on `_id`
  with `min`/`max`, which bound the index scan in index order across BSON
  types, so the ranges cover the collection exactly. A capped collection, whose
  `$natural` order is state, is still read by one cursor in that order and
  hashed in order; so is one with a clustered index. Prefix
  `rust-backup/mongo-fingerprint/v2`. The analysis reuses the catalog the
  pre-run fingerprint introspected.
- Source cursors are opened with `noCursorTimeout`, because backpressure is
  supposed to stall them: the cursor advances only when the destination has
  taken the previous chunk, and a `--max-rate` cap stalls it further. Without
  that flag a destination slower than the server's `cursorTimeoutMillis` (10
  minutes by default) killed the run with `CursorNotFound` on an untouched
  source. A deployment that forbids `noCursorTimeout` (some hosted shared tiers
  do) will refuse the `find` outright rather than fail halfway.
- Index and collection options the driver's typed
  `IndexOptions`/`CreateCollectionOptions` do not model (for example an index's
  `prepareUnique`) are read from the raw `listIndexes`/`listCollections` reply
  and carried verbatim; indexes are built with a raw `createIndexes`, and the
  read-back compares the same raw view. A destination server that does not know
  such an option refuses it at apply — a cross-major downgrade fails loudly
  instead of dropping it. An option whose value is BSON binary is refused at
  analysis. Whole numbers in a spec are compared by value: a server may store
  `expireAfterSeconds: 60.0` as `60`, and that is the same index.
- A TTL index is built only after the data read-back: the destination's TTL
  monitor would otherwise delete documents already past their expiry before
  they were compared. The catalog is verified twice, without the TTL indexes
  before they exist and with them after. Once `RESTORE VERIFIED` is printed the
  monitor is free to expire those documents, exactly as on the source.
- Views and time-series collections are not copied; the run refuses to proceed
  unless `allow_skipped_namespaces` is set (see above).
- Discrete host/port parameters are plaintext unless the server policy provides
  transport protection. A URI with `?tls=true` is the current TLS path.
- Live matrix verification requires Docker: `e2e/mongodb_matrix.sh 4 5 6 7 8 9`.
  Cross-major syntax is `source:destination`, for example
  `e2e/mongodb_matrix.sh 4:8 5:7 6:8 4:9 8:9`.
