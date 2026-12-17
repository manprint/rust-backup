#!/usr/bin/env bash
# T-PG-NOTEMP-LARGE: the source never makes PostgreSQL write a temporary file,
# however large its tables and however small its `work_mem`.
#
# A production run filled a source disk: every table was streamed
# `ORDER BY (ROW(cols)::text)`, and on a table of documents (`bytea`, rendered
# as hex text) that sort spilled the whole table into `base/pgsql_tmp` until
# `No space left on device`. The NOTEMP row of postgres_matrix.sh never saw it:
# its tables fit the default 4 MB `work_mem`, so the sort stayed in memory.
#
# This test makes a spill impossible to miss. After seeding, the source server
# runs with `work_mem = 64kB` (the minimum). The database holds a `bytea` table
# far larger than any `work_mem` the tool could choose and about a thousand
# tables, so every catalog query returns thousands of rows. The backup role is
# the superuser, so the tool sets `temp_file_limit = 0` in each of its own
# sessions: a statement of the run that wrote a single byte of temporary file
# would fail the run, and pg_stat_database would count it besides. Then:
#
#   T-PG-NOTEMP-TRAP   control: under `temp_file_limit = 0` the pre-1.5.3
#                      sorted COPY of the big table fails — the trap works.
#   T-PG-NOTEMP-COLD   a cold backup (fingerprint, analysis, transfer, audit)
#                      of the database completes and verifies.
#   T-PG-NOTEMP-HOT    a hot backup (one snapshot) completes and verifies.
#   T-PG-NOTEMP-GUARD  the source said it refuses temporary files.
#   T-PG-NOTEMP-STATS  pg_stat_database counts no temporary file and the server
#                      logged none (`log_temp_files = 0`) during either run.
#   T-PG-NOTEMP-ROLE   (PostgreSQL 15+) a read-only role that may not lower
#                      `temp_file_limit` is told how to grant it and never
#                      sends the `SET` (no ERROR in the server log); granted
#                      `SET ON PARAMETER temp_file_limit`, it forbids them.
#
# Usage: bash e2e/postgres_no_temp_files.sh [MAJOR]          (default: 13)
# Env:   RUST_BACKUP_PG_NOTEMP_MB      size of the bytea table (default 256)
#        RUST_BACKUP_PG_NOTEMP_TABLES  extra tables for the catalog (default 1000)
# Needs: docker, cargo. No sudo. Relay-only (--no-udp).
# Exits: 0 every case passed, 1 otherwise.
set -euo pipefail
cd "$(dirname "$0")/.."
source e2e/lib.sh

MAJOR=${1:-13}
MB=${RUST_BACKUP_PG_NOTEMP_MB:-256}
TABLES=${RUST_BACKUP_PG_NOTEMP_TABLES:-1000}
IMAGE="${RB_PG_IMAGE_REPO:-postgres}:${MAJOR}-alpine"
DATABASE=notemp
BIN="$RB_E2E_BIN"
WORK=$(mktemp -d)
SRC=rb-pg-notemp-src-$$
DST=rb-pg-notemp-dst-$$
PIDS=()
PASS=0
FAIL=0

pass() { printf 'PASS %s\n' "$1"; PASS=$((PASS + 1)); }
fail() { printf 'FAIL %s\n' "$1" >&2; FAIL=$((FAIL + 1)); }

cleanup() {
  local status=$?
  for pid in "${PIDS[@]:-}"; do kill -9 "$pid" >/dev/null 2>&1 || true; done
  docker rm -f "$SRC" "$DST" >/dev/null 2>&1 || true
  if [[ ${RUST_BACKUP_E2E_KEEP:-0} == 1 ]]; then
    echo "work directory kept: $WORK"
  else
    rm -rf "$WORK"
  fi
  exit "$status"
}
trap cleanup EXIT INT TERM

src_sql() { # sql [database]
  docker exec "$SRC" psql -U postgres -v ON_ERROR_STOP=1 -qtAX -d "${2:-postgres}" -c "$1"
}

# Temporary files the source server has counted, all databases together.
temp_files() {
  src_sql "SELECT coalesce(sum(temp_files), 0) || ' ' || coalesce(sum(temp_bytes), 0)
           FROM pg_stat_database"
}

# Lines the source server logged about a temporary file (`log_temp_files = 0`)
# or a statement stopped by `temp_file_limit`. Not the bare word: with
# `log_statement = all` the server also logs the tool's own `SET`.
temp_log_lines() {
  docker logs "$SRC" 2>&1 | grep -c -E 'temporary file:|exceeds temp_file_limit' || true
}

# `grep -q` would close the pipe early, and under pipefail the writer's SIGPIPE
# fails the test.
log_has() { # log pattern
  rb_strip_ansi <"$1" | grep -E "$2" >/dev/null
}

rb_build_release

SRC_PORT=$(rb_free_port)
DST_PORT=$(rb_free_port)
CTRL_PORT=$(rb_free_port)
rb_pg_start "$SRC" "$IMAGE" "$SRC_PORT" || exit 1
rb_pg_start "$DST" "$IMAGE" "$DST_PORT" || exit 1

echo "seeding ${MB} MiB of bytea and ${TABLES} tables into ${DATABASE} (PostgreSQL ${MAJOR})"
src_sql "CREATE DATABASE ${DATABASE}"
# Documents as Odoo's DMS stores them: one row per file, the content in bytea.
# 128 KiB of md5 output per row, which pglz cannot compress, so the table is
# as large on disk as it is in the COPY.
src_sql "CREATE TABLE dms_file (id bigint PRIMARY KEY, name text NOT NULL,
           mimetype text, content_binary bytea)" "$DATABASE"
src_sql "INSERT INTO dms_file
           SELECT g, 'file-' || g || '.pdf', 'application/pdf',
                  (SELECT decode(string_agg(md5(g || ':' || i), ''), 'hex')
                   FROM generate_series(1, 8192) i)
           FROM generate_series(1, ${MB} * 8) g" "$DATABASE"
# A catalog of thousands of columns, indexes and constraints.
src_sql "DO \$\$ BEGIN
           FOR i IN 1..${TABLES} LOOP
             EXECUTE format('CREATE TABLE app_%s (id serial PRIMARY KEY, name text NOT NULL,
               code varchar(32) UNIQUE, amount numeric(12,2) DEFAULT 0, note text,
               created timestamptz DEFAULT now(), ref_id int, active boolean DEFAULT true)', i);
             EXECUTE format('INSERT INTO app_%s (name, code, ref_id)
               SELECT ''n'' || g, ''c'' || g, g FROM generate_series(1, 20) g', i);
           END LOOP;
         END \$\$" "$DATABASE"
src_sql "VACUUM ANALYZE" "$DATABASE"
echo "table size: $(src_sql "SELECT pg_size_pretty(pg_total_relation_size('dms_file'))" "$DATABASE")"

# From here on, every sort or hash that needs more than 64 kB spills.
src_sql "ALTER SYSTEM SET work_mem = '64kB'"
src_sql "SELECT pg_reload_conf()" >/dev/null
sleep 1
[[ $(src_sql "SHOW work_mem") == 64kB ]] || { echo "work_mem did not apply" >&2; exit 1; }

# T-PG-NOTEMP-TRAP: the query 1.5.2 streamed every table with, in a session
# that forbids temporary files as the tool's do.
if docker exec "$SRC" psql -U postgres -v ON_ERROR_STOP=1 -qtAX -d "$DATABASE" \
  -c "SET temp_file_limit = 0" -c \
  "COPY (SELECT id, name, mimetype, content_binary FROM dms_file
         ORDER BY (ROW(id, name, mimetype, content_binary)::text) COLLATE \"C\")
   TO STDOUT (FORMAT binary)" >/dev/null 2>"$WORK/trap.err"; then
  fail "T-PG-NOTEMP-TRAP the sorted COPY completed: the trap does not catch a spill"
elif grep -q 'temp_file_limit' "$WORK/trap.err"; then
  pass "T-PG-NOTEMP-TRAP the pre-1.5.3 sorted COPY is stopped by temp_file_limit"
else
  fail "T-PG-NOTEMP-TRAP the sorted COPY failed for another reason: $(cat "$WORK/trap.err")"
fi

stats_before=$(temp_files)
log_before=$(temp_log_lines)

"$BIN" server --bind-addr 127.0.0.1 --control-port "$CTRL_PORT" >"$WORK/server.log" 2>&1 &
PIDS+=("$!")
sleep 1

run_pair() { # name [extra args for both peers...]
  local name=$1
  shift
  RUST_BACKUP_PASSWORD="$RB_PG_PASSWORD" "$BIN" postgres source \
    --to "127.0.0.1:${CTRL_PORT}" --channel "pg-$name" --no-udp --insecure \
    --host 127.0.0.1 --port "$SRC_PORT" --user postgres --database "$DATABASE" \
    --sslmode disable "$@" >"$WORK/$name.src.log" 2>&1 &
  local src_pid=$!
  PIDS+=("$src_pid")
  sleep 1
  RUST_BACKUP_PASSWORD="$RB_PG_PASSWORD" "$BIN" postgres destination \
    --to "127.0.0.1:${CTRL_PORT}" --channel "pg-$name" --no-udp --insecure --yes --admin \
    --host 127.0.0.1 --port "$DST_PORT" --user postgres --sslmode disable "$@" \
    >"$WORK/$name.dst.log" 2>&1 &
  local dst_pid=$!
  PIDS+=("$dst_pid")
  SRC_RC=0 DST_RC=0
  wait "$src_pid" || SRC_RC=$?
  wait "$dst_pid" || DST_RC=$?
}

check_run() { # name label
  local proved=1
  if [[ $1 == hot ]]; then
    # A hot backup is not audited, so it carries its own verdict.
    log_has "$WORK/$1.src.log" 'BACKUP VERIFIED \(hot backup\): destination read-back matches' &&
      log_has "$WORK/$1.dst.log" 'status="?verified"?' || proved=0
  else
    rb_assert_formal_verification "$WORK/$1.src.log" "$WORK/$1.dst.log" >/dev/null 2>&1 || proved=0
  fi
  if (( SRC_RC == 0 && DST_RC == 0 && proved == 1 )); then
    pass "$2 both peers exited 0 and the restore carries its read-back proof"
  else
    fail "$2 source=$SRC_RC destination=$DST_RC"
    rb_strip_ansi <"$WORK/$1.src.log" | grep -E 'ERROR|error|temp' | tail -5 >&2 || true
    rb_strip_ansi <"$WORK/$1.dst.log" | grep -E 'ERROR|error' | tail -5 >&2 || true
  fi
}

run_pair cold
check_run cold "T-PG-NOTEMP-COLD"

docker exec "$DST" psql -U postgres -v ON_ERROR_STOP=1 -qtAX -c "DROP DATABASE ${DATABASE}"
run_pair hot --hot-backup
check_run hot "T-PG-NOTEMP-HOT"

guarded=0
for name in cold hot; do
  log_has "$WORK/$name.src.log" 'source sessions refuse temporary files' &&
    guarded=$((guarded + 1))
done
if (( guarded == 2 )); then
  pass "T-PG-NOTEMP-GUARD both runs forbade temporary files on the source (temp_file_limit = 0)"
else
  fail "T-PG-NOTEMP-GUARD only ${guarded} of 2 runs reported temp_file_limit = 0"
fi

stats_after=$(temp_files)
log_after=$(temp_log_lines)
if [[ $stats_before == "$stats_after" && $log_before == "$log_after" ]]; then
  pass "T-PG-NOTEMP-STATS no temporary file on the source (pg_stat_database: ${stats_after}; log lines: ${log_after} before and after)"
else
  fail "T-PG-NOTEMP-STATS temporary files on the source: pg_stat_database ${stats_before} -> ${stats_after}, log lines ${log_before} -> ${log_after}"
  docker logs "$SRC" 2>&1 | grep -E -B2 'temporary file:|exceeds temp_file_limit' | tail -20 >&2 || true
fi

if (( MAJOR >= 15 )); then
  src_sql "CREATE ROLE rb_reader LOGIN PASSWORD 'reader' IN ROLE pg_read_all_data"
  plan_as_reader() { # log
    RUST_BACKUP_PASSWORD=reader "$BIN" plan postgres --host 127.0.0.1 --port "$SRC_PORT" \
      --user rb_reader --database "$DATABASE" --sslmode disable >"$1" 2>&1
  }
  denied_before=$(docker logs "$SRC" 2>&1 | grep -c 'permission denied to set parameter' || true)
  plan_as_reader "$WORK/reader.log" || true
  denied_after=$(docker logs "$SRC" 2>&1 | grep -c 'permission denied to set parameter' || true)
  if log_has "$WORK/reader.log" 'source role rb_reader may not lower temp_file_limit' &&
    [[ $denied_before == "$denied_after" ]]; then
    pass "T-PG-NOTEMP-ROLE without the privilege: reported, and no refused SET on the source"
  else
    fail "T-PG-NOTEMP-ROLE without the privilege: report missing or a refused SET logged (${denied_before} -> ${denied_after})"
  fi
  src_sql "GRANT SET ON PARAMETER temp_file_limit TO rb_reader"
  plan_as_reader "$WORK/reader-granted.log" || true
  if log_has "$WORK/reader-granted.log" 'source sessions refuse temporary files'; then
    pass "T-PG-NOTEMP-ROLE with SET ON PARAMETER temp_file_limit: temporary files forbidden"
  else
    fail "T-PG-NOTEMP-ROLE with SET ON PARAMETER temp_file_limit: not forbidden"
    tail -5 "$WORK/reader-granted.log" >&2 || true
  fi
fi

echo "T-PG-NOTEMP-LARGE summary: ${PASS} pass, ${FAIL} fail"
(( FAIL == 0 ))
