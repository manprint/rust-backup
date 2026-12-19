# QA guide

Everything below is runnable from a clean checkout by someone who has never seen
this repository. Prerequisites are stated per scenario: nothing, Docker, or an
approved `sudo -n` rule.

## Build

```bash
cargo build --release --all-features
```

`--all-features` includes the direct UDP/QUIC path. `cargo build
--no-default-features` produces the relay-only binary, which is also gated in CI.

The full quality gate is one command, and it is what CI's `rust-quality` job
runs:

```bash
bash scripts/gates.sh
```

It chains `cargo fmt --all --check`, `cargo clippy --all-targets --all-features
-- -D warnings`, both builds, both test suites (`--all-features` and the
relay-only `--no-default-features`), `cargo doc --all-features --no-deps` with
`RUSTDOCFLAGS=-D warnings` — a public item that links to a `pub(crate)` one is
an error there and nowhere else — `scripts/crate_invariants.sh`,
`scripts/source_readonly_lint.sh` (plus its
`--selftest`, so a lint that can no longer detect a write fails the gate),
`scripts/help_parity.sh` and `scripts/docs_parity.sh` (also with its
`--selftest`, for the same reason).

The last two are the documentation surface, and both are runnable on their
own:

```bash
bash scripts/env_inventory.sh          # TSV: command, flag, variable, default, help
bash scripts/docs_parity.sh            # the operator guide against that inventory
bash scripts/docs_parity.sh --selftest # prove the check can still fail
```

`env_inventory.sh` reads the clap help of every command surface plus the direct
`env::var` reads, so it is the one place that knows the real flag and variable
surface; `docs_parity.sh` checks `docs/usage/` against it — each flag documented
in the chapter that owns it, each row naming the variable and default clap
prints, every variable listed in `docs/usage/10-variabili-ambiente.md`, and no
document naming a variable the program never reads. Both accept
`RUST_BACKUP_BIN=/absolute/binary` instead of building.

## The shape of every run

Three processes: one coordination server, and a source and a destination that
pair on the same `--channel`. The source is always read-only; the destination is
the only side that writes.

```bash
target/release/rust-backup server --bind-addr 127.0.0.1 --control-port 7839
target/release/rust-backup filesystem source      --to 127.0.0.1:7839 --channel qa-fs --root ./source
target/release/rust-backup filesystem destination --to 127.0.0.1:7839 --channel qa-fs --yes --root ./destination
```

TLS is the same server command plus `--tls-cert CERT --tls-key KEY`; clients then
use the TLS options and never combine TLS with `--insecure`. `--insecure` exists
for loopback testing only.

Start the source first: it registers as the channel's provider, and the
destination consumes it.

## One worked example per module

Credentials belong in the environment, not in argv: `/proc/<pid>/cmdline` is
world-readable for the whole run, `/proc/<pid>/environ` is not. Every module
parameter has an env var (`RUST_BACKUP_PASSWORD`, `RUST_BACKUP_URI`,
`RUST_BACKUP_SECRET_KEY`, …) — see `docs/usage/10-variabili-ambiente.md` for the full list.

**postgres** — source needs a read-only account that can read the catalogs, the
copied tables *and every sequence*; destination needs cluster administration
(`--admin`), plus `--overwrite` to replace an existing target database —
confirmed by naming the destination server: typed at the prompt, or
`--confirm-overwrite host:port` when nobody is at a terminal (`--yes` never
confirms an overwrite).

```bash
RUST_BACKUP_PASSWORD=… target/release/rust-backup postgres source \
  --to coordinator:7839 --channel qa-pg \
  --host pg-source --port 5432 --user backup_readonly --database appdb --sslmode require

RUST_BACKUP_PASSWORD=… target/release/rust-backup postgres destination \
  --to coordinator:7839 --channel qa-pg --yes --admin \
  --overwrite --confirm-overwrite pg-destination:5432 \
  --host pg-destination --port 5432 --user postgres --sslmode require
```

**mongodb** — omit `--database` to copy every non-system database.

```bash
RUST_BACKUP_URI='mongodb://backup:…@mongo-source:27017/?authSource=admin' \
  target/release/rust-backup mongodb source --to coordinator:7839 --channel qa-mg --database app

RUST_BACKUP_URI='mongodb://root:…@mongo-destination:27017/?authSource=admin' \
  target/release/rust-backup mongodb destination --to coordinator:7839 --channel qa-mg --yes
```

**filesystem** — ownership and modes are reproduced only when the destination
runs as root; a non-root destination refuses the plan unless
`--no-preserve-ownership` opts out explicitly.

```bash
target/release/rust-backup filesystem source      --to coordinator:7839 --channel qa-fs --root /srv/data
sudo target/release/rust-backup filesystem destination --to coordinator:7839 --channel qa-fs --yes --root /srv/restored
```

**s3** — works against AWS S3 and MinIO; `--path-style` is the default when an
`--endpoint` is set.

```bash
RUST_BACKUP_ACCESS_KEY=… RUST_BACKUP_SECRET_KEY=… target/release/rust-backup s3 source \
  --to coordinator:7839 --channel qa-s3 --bucket source-bucket --prefix in/ --region eu-south-1

RUST_BACKUP_ACCESS_KEY=… RUST_BACKUP_SECRET_KEY=… target/release/rust-backup s3 destination \
  --to coordinator:7839 --channel qa-s3 --yes --bucket destination-bucket --prefix out/ --region eu-south-1
```

## Dry run, and many targets at once

`rust-backup plan MODULE source …` prints the plan and touches nothing else —
use it to inspect what a run would copy, and to see what a module *refuses* to
copy before committing to a window.

`rust-backup run --config targets.yml --parallel-targets 4` drives several
source/destination pairs from one YAML file; `--fail-fast` skips the targets
that have not started yet (reported as `not started`) and never interrupts the
ones already running. Ready-made templates, one per module, are in
`examples/`: `filesystem-session.yml`, `postgres-session.yml`,
`mongodb-session.yml`, `s3-session.yml`, and `session.yml` for a mixed run.
Replace `coordinator.example` and every `CHANGE_ME` before use.

## Reading the output

`--max-rate BYTES_PER_SECOND` limits aggregate source output. `--carriers N` is
valid for filesystem (up to 32); postgres, mongodb and S3 negotiate down to one.
`--carriers` is a *request*: read the count the run actually used off the line
both peers log once negotiation settles, and report the logged number rather
than the requested one.

```
negotiated data plane carriers=4 separate_data_streams=true
```

A progress line, every 5 seconds per source/destination label, starts with the
stage the run is in (`connecting`, `audit`, `analyze`, `handshake`, `preflight`, `transfer`,
`finalize`, `verify`, `waiting`), reports that stage's own counters and rate over
the last interval, and ends with the time spent in the stage:

```
transfer: items 3/4  14.94 MiB/~16.00 MiB  (93.4%)  1019.60 KiB/s, 15s in this stage  target_label=filesystem/Destination channel=qa
verify: reading the restored data back, items 1/4  4.00 MiB/14.94 MiB  (26.8%)  3.10 MiB/s, 1s in this stage  target_label=filesystem/Destination channel=qa
```

`~` marks the plan's byte estimate, which is replaced by the actual total when
the transfer ends. The last line is `done: …` or `failed during <stage> after <duration>: <reason> …`. The source's `handshake` line names its step (waiting for the destination to open the plan stream, or plan sent and waiting for the decision), each bounded by `RUST_BACKUP_PLAN_TIMEOUT`; a multi-target `run` lists every failed target in its final error.

Exit `0` is not by itself the success criterion. It additionally requires both
peer logs to end with `status="verified"` at `100.0%`, matching 64-character
payload BLAKE3 values, and the respective `BACKUP VERIFIED` / `RESTORE VERIFIED`
messages. The destination proof comes from re-introspection plus a complete
read-back of the persisted payload, never from writes having returned success.
A destination run with `--dangerous-skip-verify` also exits `0`, but ends with
`status="unverified"`, `BACKUP COMPLETED — NOT VERIFIED` / `RESTORE COMPLETED —
NOT VERIFIED` and a `BEST-EFFORT RESTORE REPORT`: it is never a pass for a
fidelity test, only for the best-effort cases below.

Exit codes: 0 success, 1 any other failure, 2 configuration, 3 preflight, 4 plan
rejection, 5 integrity *or* apply *or* verify, 6 source mutation, 7
transport/connect. The same table is in [docs/usage/11-codici-uscita.md](usage/11-codici-uscita.md).

## When a run fails

A failed run leaves nothing that can pass for a copy: the filesystem module
deletes its active partial file, postgres drops the databases the run created,
mongodb drops the collections it created, and S3 aborts every multipart upload it
started. Each of those is logged. The one exception is a best-effort
destination (`--dangerous-skip-verify`): it removes nothing it wrote (S3 still
aborts an unfinished multipart upload), and its `run STOPPED` report says what
had failed. When the destination is killed outright, or its
backend dies, cleanup is impossible by construction — the leftover is then
uncertified and a later restore refuses the dirty destination rather than merging
into it.

Attach both peer logs and the exact command lines when reporting a failure. The
first line to look at is the process's own last line: it is the error it exited
with, and it starts with its phase — `[Connect]`, `[Analyze]`, `[Validate]`,
`[Transfer]`, `[Apply]`, `[Verify]` or `[Teardown]`.

## Source immutability

Every run is bracketed by two source measurements, and the guards that make a
write impossible in the first place — read-only sessions, statement and command
allowlists, the read-only lint in the gates, and the server-log assertions in
the e2e suite — are documented per module, with the test that proves each one,
in [docs/IMMUTABILITY.md](IMMUTABILITY.md).

## The test matrix

The catalogue of cases each fidelity runner covers, row by row, is
`docs/testing/POSTGRES_MATRIX.md` and `docs/testing/FILESYSTEM_MATRIX.md`. Those
documents list the row IDs the runners print; they never record execution status.

No privileges, no Docker beyond MinIO:

```bash
bash e2e/full_matrix.sh
```

It runs plain and TLS relay smoke with one and four carriers, two-target
sessions, the non-backend part of the fault matrix, and MinIO. Add
`RUST_BACKUP_FULL_DB_MATRIX=1` for the Docker PostgreSQL/MongoDB matrices
(PostgreSQL 10–19 including cross-major pairs, MongoDB 4–9).

The PostgreSQL matrix also runs on PostGIS images, which is the only
configuration that exercises the `M-PG-GIS-*` rows — an extension that owns
rules and a relation registered with `pg_extension_config_dump`:

```bash
RB_PG_IMAGE_REPO=postgis/postgis bash e2e/postgres_matrix.sh 16
RB_PG_IMAGE_REPO=postgis/postgis bash e2e/postgres_matrix.sh 12:16
```

A cross-major PostGIS pair ships two PostGIS versions, so the case runs with
`--extension-version default` and `M-PG-GIS-06` first asserts that the same pair
is refused at preflight without it. In CI this is jobs `postgres-postgis`
(majors 10–19) and `postgres-postgis-cross-version` (`12:16`, `18:19`); the four
PostgreSQL e2e jobs carry `timeout-minutes: 80`.

Memory is proved separately, because a matrix row cannot show it: one 2 GiB
table is moved end to end while the resident set of both peers is sampled once a
second, and each peak must stay under 256 MiB — the table never fits in either
process, so a regression that buffered an item would show immediately.

```bash
bash e2e/postgres_large_table.sh 16
```

In CI this is the job `postgres-large` (`timeout-minutes: 40`).

The hot backup (`--hot-backup`) is proved against a source that keeps being
written: a writer inserts parent/child pairs linked by a foreign key for the
whole transfer, slowed with `--max-rate` so writes land between one table's
`COPY` and the next. The restore must carry both hot-backup headlines with one
commitment, every child must have its parent and no sequence may be behind its
table; the same writes under a cold backup must still end in exit `6`, a
and a destination without the flag must refuse the plan (exit `3`).

```bash
bash e2e/postgres_hot_backup.sh 16
```

In CI this is the job `postgres-hot-backup` (`timeout-minutes: 40`).

The other modules have no snapshot: a hot backup copies each item as it is when
it is read and skips one found changed or removed by then. `e2e/hot_backup_test.sh`
runs a writer against a filesystem tree (appends, removals, new files), an S3
bucket (rewrites, removals, new objects) and a MongoDB database (inserts,
updates, deletes) for a whole run cut into segments. Both peers must exit `0`
with one hot-backup commitment, the skipped items must be named and counted,
every restored file or object must be a state the source really held, and the
same writes under a cold backup must still end in exit `6`.

```bash
bash e2e/hot_backup_test.sh
```

In CI this is the job `hot-backup` (`timeout-minutes: 40`).

The best-effort restore (`--dangerous-skip-verify`) is proved per module
against a destination that refuses part of the copy: PostgreSQL 16 into 13 (a
multirange table, a `BEGIN ATOMIC` function, a `NULLS NOT DISTINCT`
constraint, `pg_database_owner`), MongoDB documents a validator rejects, files
in a directory the destination cannot write and — on a hot backup — a source
file nobody can read, S3 objects a destination policy denies (one of them
multipart) plus a stale key in the prefix. Each case must end with both peers
at exit `0`, NOT VERIFIED and `status="unverified"`, every refused piece named
in the report (counted exactly where the count is known), everything else
whole, and nothing removed — also when the source dies mid-load or the
destination is interrupted. A guard (an existing database, collection or
object, a non-empty root) must still refuse with exit `3`. The source must be
unchanged, and for PostgreSQL, MongoDB and S3 its server log or trace must
hold only reads.

```bash
bash e2e/dangerous_skip_verify.sh                     # all four modules
bash e2e/dangerous_skip_verify.sh postgres mongodb    # just these
```

In CI the PostgreSQL and MongoDB cases are the job `dangerous-skip-verify`; the
filesystem and S3 cases run in `full_matrix.sh` (the `core` job).

Every published MongoDB 8 image refuses to start on Linux 6.19 and newer
(SERVER-121912). On such a kernel `e2e/mongodb_matrix.sh` prints a `NOTE` and
restarts the container once with `GLIBC_TUNABLES=glibc.pthread.rseq=1`: glibc
then keeps rseq, the server's TCMalloc runs without per-CPU caches (slower
allocation, the same server), and mongod's own startup guard accepts it. Only if
that second start also fails does the script print a `SKIP` naming the kernel
and exit 77 when nothing ran, which `e2e/full_matrix.sh` renders as a `SKIP` row
rather than a pass or a failure. Nothing else in the suite depends on MongoDB 8.

The fault matrix is also runnable on its own, and takes a group name so a failed
group can be re-run alone (Docker is needed only for the backend groups):

```bash
bash e2e/fault_matrix.sh                       # every group
bash e2e/fault_matrix.sh postgres              # just one
# groups: filesystem immutability postgres mongodb s3 protocol exitcodes
```

Run `e2e/s3_aws_test.sh` separately for the explicitly credential-gated AWS
procedure described in `docs/modules/S3.md`; without the gate it prints `SKIP`.

Privileged filesystem, real-ENOSPC, netns and bandwidth tests are opt-in:

```bash
RUST_BACKUP_PRIVILEGED=1 bash e2e/full_matrix.sh
```

They require the approved `sudo -n` setup and are never silently counted as
passes when skipped. The aggregate invokes the exact paths
`filesystem_netns_test.sh`, `filesystem_matrix.sh`, `filesystem_disk_full.sh`,
`transport_netns_test.sh`, and `bandwidth_netem.sh` (which also carries the
one-vs-four-carrier proof). In CI the first three are the job
`filesystem-privileged` (`timeout-minutes: 45`); `filesystem_matrix.sh` walks
every `M-FS-*` row twice, once as root and once as an unprivileged user, so the
rows that need a capability and the rows that must work without one are both
proven.

The current wildcard rule over `e2e/*` is suitable only for a disposable test
host: because the repository is user-writable, it is effectively an
arbitrary-root grant. A persistent or shared runner should instead use a
root-owned wrapper that validates every operation and input.
