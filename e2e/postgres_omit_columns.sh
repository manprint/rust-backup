#!/usr/bin/env bash
# T-PG-OMIT: a copy without some columns (`--omit-column` on the source,
# `--accept-omitted-columns` on the destination).
#
# The source database holds a table of documents as Odoo's DMS stores them:
# the content in a nullable `bytea` with a plain view over it, a thumbnail
# column with a default, and indexed and NOT NULL columns besides. Then:
#
#   T-PG-OMIT-PLAN          the dry-run plan shows the table as a partial_table
#                           and the source logs what stays behind.
#   T-PG-OMIT-MISS          an entry that names no column omits nothing, says
#                           so, and leaves the plan whole.
#   T-PG-OMIT-REFUSE-SRC    a NOT NULL column, an indexed one and one a
#                           materialized view reads are refused at analysis,
#                           each naming why.
#   T-PG-OMIT-REFUSE-DST    without --accept-omitted-columns the destination
#                           refuses the plan and writes nothing.
#   T-PG-OMIT-COLD          accepted: both peers verify, each omitted column is
#                           a deviation, the destination holds NULL in them and
#                           every other value of the source, and the source
#                           still holds its documents.
#   T-PG-OMIT-HOT           the same in a hot backup (one snapshot).
#   T-PG-OMIT-OLD-PEER      a destination that predates the feature (1.7.1)
#                           refuses the plan at preflight and writes nothing.
#                           RB_E2E_OLD_IMAGE overrides the image; one that
#                           cannot be pulled skips the case.
#
# Usage: bash e2e/postgres_omit_columns.sh [MAJOR]           (default: 16)
# Needs: docker, cargo. No sudo. Relay-only (--no-udp).
# Exits: 0 every case passed, 1 otherwise.
set -euo pipefail
cd "$(dirname "$0")/.."
source e2e/lib.sh

MAJOR=${1:-16}
IMAGE="${RB_PG_IMAGE_REPO:-postgres}:${MAJOR}-alpine"
OLD_IMAGE=${RB_E2E_OLD_IMAGE:-ghcr.io/manprint/rust-backup:1.7.1}
DATABASE=omit
BIN="$RB_E2E_BIN"
WORK=$(mktemp -d)
SRC=rb-pg-omit-src-$$
DST=rb-pg-omit-dst-$$
OLD=rb-pg-omit-old-$$
PIDS=()
PASS=0
FAIL=0

pass() { printf 'PASS %s\n' "$1"; PASS=$((PASS + 1)); }
fail() { printf 'FAIL %s\n' "$1" >&2; FAIL=$((FAIL + 1)); }

cleanup() {
  local status=$?
  for pid in "${PIDS[@]:-}"; do kill -9 "$pid" >/dev/null 2>&1 || true; done
  docker rm -f "$SRC" "$DST" "$OLD" >/dev/null 2>&1 || true
  if [[ ${RUST_BACKUP_E2E_KEEP:-0} == 1 ]]; then
    echo "work directory kept: $WORK"
  else
    rm -rf "$WORK"
  fi
  exit "$status"
}
trap cleanup EXIT INT TERM

src_sql() { # sql [database]
  docker exec "$SRC" psql -U postgres -v ON_ERROR_STOP=1 -qtAX -d "${2:-$DATABASE}" -c "$1"
}
dst_sql() { # sql [database]
  docker exec "$DST" psql -U postgres -v ON_ERROR_STOP=1 -qtAX -d "${2:-$DATABASE}" -c "$1"
}
dst_has_database() {
  [[ $(dst_sql "SELECT count(*) FROM pg_database WHERE datname = '${DATABASE}'" postgres) == 1 ]]
}
drop_destination() {
  dst_sql "DROP DATABASE IF EXISTS ${DATABASE}" postgres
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

echo "seeding ${DATABASE} (PostgreSQL ${MAJOR})"
src_sql "CREATE DATABASE ${DATABASE}" postgres
# 400 documents of 32 KiB of md5 output each (incompressible, so stored out of
# line in TOAST), 40 of them without content; a thumbnail with a default; a
# NOT NULL name and an indexed checksum.
src_sql "CREATE TABLE dms_file (id bigint PRIMARY KEY, name text NOT NULL, checksum text,
           mimetype text, thumb bytea DEFAULT '\\x00'::bytea, content_binary bytea)"
src_sql "CREATE INDEX dms_file_checksum ON dms_file (checksum)"
src_sql "INSERT INTO dms_file
           SELECT g, 'file-' || g || '.pdf', md5(g::text), 'application/pdf',
                  decode(md5('t' || g), 'hex'),
                  CASE WHEN g % 10 = 0 THEN NULL ELSE
                    (SELECT decode(string_agg(md5(g || ':' || i), ''), 'hex')
                     FROM generate_series(1, 2048) i) END
           FROM generate_series(1, 400) g"
# A plain view over the content holds no data: it does not stop the omission.
src_sql "CREATE VIEW dms_file_pdf AS SELECT id, content_binary FROM dms_file"
# A table the omission does not touch, and a materialized view that reads one
# of its columns: that column cannot be omitted.
src_sql "CREATE TABLE note (id int PRIMARY KEY, body text, attachment bytea)"
src_sql "INSERT INTO note SELECT g, 'note ' || g, decode(md5(g::text), 'hex') FROM generate_series(1, 50) g"
src_sql "CREATE MATERIALIZED VIEW note_with_attachment AS
           SELECT id FROM note WHERE attachment IS NOT NULL"
src_sql "VACUUM ANALYZE"

# Fingerprint of what must arrive whole: every column but the omitted ones.
kept_digest() { # psql function
  "$1" "SELECT md5(string_agg(concat_ws('|', id, name, checksum, mimetype), ',' ORDER BY id))
        || ':' || (SELECT md5(string_agg(concat_ws('|', id, body, encode(attachment, 'hex')), ','
                   ORDER BY id)) FROM note)
        FROM dms_file"
}
SOURCE_KEPT=$(kept_digest src_sql)
SOURCE_CONTENT=$(src_sql "SELECT count(content_binary) || ' ' || count(thumb) || ' '
                          || md5(string_agg(encode(content_binary, 'hex'), '' ORDER BY id))
                          FROM dms_file")

"$BIN" server --bind-addr 127.0.0.1 --control-port "$CTRL_PORT" >"$WORK/server.log" 2>&1 &
PIDS+=("$!")
sleep 1

plan() { # log [args...]
  local log=$1
  shift
  RUST_BACKUP_PASSWORD="$RB_PG_PASSWORD" "$BIN" plan postgres --host 127.0.0.1 \
    --port "$SRC_PORT" --user postgres --database "$DATABASE" --sslmode disable "$@" \
    >"$log" 2>&1
}

# Source args go before `--`, destination args after it.
run_pair() { # name [source args...] -- [destination args...]
  local name=$1
  shift
  local source_args=() destination_args=()
  while (($#)) && [[ $1 != -- ]]; do source_args+=("$1"); shift; done
  (($#)) && shift
  destination_args=("$@")
  RUST_BACKUP_PASSWORD="$RB_PG_PASSWORD" "$BIN" postgres source \
    --to "127.0.0.1:${CTRL_PORT}" --channel "pg-$name" --no-udp --insecure \
    --host 127.0.0.1 --port "$SRC_PORT" --user postgres --database "$DATABASE" \
    --sslmode disable "${source_args[@]}" >"$WORK/$name.src.log" 2>&1 &
  local src_pid=$!
  PIDS+=("$src_pid")
  sleep 1
  RUST_BACKUP_PASSWORD="$RB_PG_PASSWORD" "$BIN" postgres destination \
    --to "127.0.0.1:${CTRL_PORT}" --channel "pg-$name" --no-udp --insecure --yes --admin \
    --host 127.0.0.1 --port "$DST_PORT" --user postgres --sslmode disable \
    "${destination_args[@]}" >"$WORK/$name.dst.log" 2>&1 &
  local dst_pid=$!
  PIDS+=("$dst_pid")
  SRC_RC=0 DST_RC=0
  wait "$src_pid" || SRC_RC=$?
  wait "$dst_pid" || DST_RC=$?
}

dump_logs() { # name
  rb_strip_ansi <"$WORK/$1.src.log" | grep -E 'ERROR|error|refus' | tail -5 >&2 || true
  rb_strip_ansi <"$WORK/$1.dst.log" | grep -E 'ERROR|error|refus' | tail -5 >&2 || true
}

# T-PG-OMIT-PLAN
if plan "$WORK/plan.log" --omit-column public.dms_file.content_binary &&
  log_has "$WORK/plan.log" 'partial_table +omit\.public\.dms_file' &&
  log_has "$WORK/plan.log" 'omitting column omit\.public\.dms_file\.content_binary: 360 value\(s\)' &&
  log_has "$WORK/plan.log" '1 column\(s\) omitted \('; then
  pass "T-PG-OMIT-PLAN the plan carries dms_file as a partial_table, 360 values left behind"
else
  fail "T-PG-OMIT-PLAN"
  tail -20 "$WORK/plan.log" >&2
fi

# T-PG-OMIT-MISS
if plan "$WORK/miss.log" --omit-column public.dms_files.content_binary,other.public.dms_file.content_binary &&
  log_has "$WORK/miss.log" 'omit_columns entry public\.dms_files\.content_binary names no column' &&
  log_has "$WORK/miss.log" 'omit_columns entry other\.public\.dms_file\.content_binary names no column' &&
  ! log_has "$WORK/miss.log" 'partial_table|omitted \('; then
  pass "T-PG-OMIT-MISS an entry that names no column omits nothing and says so"
else
  fail "T-PG-OMIT-MISS"
  tail -20 "$WORK/miss.log" >&2
fi

# T-PG-OMIT-REFUSE-SRC
refused=0
for case in 'public.dms_file.name|NOT NULL' \
  'public.dms_file.checksum|index public\.dms_file_checksum' \
  'public.note.attachment|materialized view public\.note_with_attachment' \
  'public.dms_file.id|NOT NULL'; do
  column=${case%%|*} why=${case#*|}
  if ! plan "$WORK/refuse.log" --omit-column "$column" &&
    log_has "$WORK/refuse.log" "column omit\\.${column//./\\.} cannot be omitted" &&
    log_has "$WORK/refuse.log" "$why"; then
    refused=$((refused + 1))
  else
    echo "not refused as expected: $column ($why)" >&2
    tail -5 "$WORK/refuse.log" >&2
  fi
done
if ((refused == 4)); then
  pass "T-PG-OMIT-REFUSE-SRC NOT NULL, indexed and materialized-view columns refused at analysis"
else
  fail "T-PG-OMIT-REFUSE-SRC only ${refused} of 4 refused"
fi

# T-PG-OMIT-REFUSE-DST
run_pair refuse --omit-column public.dms_file.content_binary --
if ((SRC_RC != 0 && DST_RC != 0)) &&
  log_has "$WORK/refuse.dst.log" 'omitted_columns' &&
  log_has "$WORK/refuse.dst.log" 'accept-omitted-columns' &&
  ! dst_has_database; then
  pass "T-PG-OMIT-REFUSE-DST without consent the destination refuses and writes nothing"
else
  fail "T-PG-OMIT-REFUSE-DST source=$SRC_RC destination=$DST_RC"
  dump_logs refuse
fi

check_accepted() { # name label
  local name=$1 label=$2 proved=1 deviations=0 log
  if [[ $name == hot ]]; then
    log_has "$WORK/$name.src.log" 'BACKUP VERIFIED \(hot backup\): destination read-back matches' &&
      log_has "$WORK/$name.dst.log" 'RESTORE VERIFIED' || proved=0
  else
    rb_assert_formal_verification "$WORK/$name.src.log" "$WORK/$name.dst.log" >/dev/null 2>&1 || proved=0
  fi
  for log in "$WORK/$name.src.log" "$WORK/$name.dst.log"; do
    log_has "$log" 'deviation: column omit\.public\.dms_file\.content_binary omitted by the source \(omit_columns\): restored as NULL, 360 value\(s\)' &&
      log_has "$log" 'deviation: column omit\.public\.dms_file\.thumb omitted by the source' &&
      deviations=$((deviations + 1))
  done
  local restored kept content
  restored=$(dst_sql "SELECT count(*) || ' ' || count(content_binary) || ' ' || count(thumb) FROM dms_file" || true)
  kept=$(kept_digest dst_sql || true)
  content=$(src_sql "SELECT count(content_binary) || ' ' || count(thumb) || ' '
                     || md5(string_agg(encode(content_binary, 'hex'), '' ORDER BY id))
                     FROM dms_file")
  if ((SRC_RC == 0 && DST_RC == 0 && proved == 1 && deviations == 2)) &&
    [[ $restored == '400 0 0' && $kept == "$SOURCE_KEPT" && $content == "$SOURCE_CONTENT" ]]; then
    pass "$label verified with both columns as deviations; destination NULL there and whole elsewhere; source untouched"
  else
    fail "$label source=$SRC_RC destination=$DST_RC proved=$proved deviations=$deviations restored='$restored' kept-match=$([[ $kept == "$SOURCE_KEPT" ]] && echo yes || echo no) source-content-match=$([[ $content == "$SOURCE_CONTENT" ]] && echo yes || echo no)"
    dump_logs "$name"
  fi
}

# T-PG-OMIT-COLD: one column by flag, one by environment, database-qualified.
RUST_BACKUP_OMIT_COLUMN=public.dms_file.content_binary,omit.public.dms_file.thumb \
  run_pair cold -- --accept-omitted-columns
check_accepted cold "T-PG-OMIT-COLD"

# T-PG-OMIT-HOT
drop_destination
run_pair hot --hot-backup --omit-column public.dms_file.content_binary \
  --omit-column '"omit"."public"."dms_file"."thumb"' -- --hot-backup --accept-omitted-columns
check_accepted hot "T-PG-OMIT-HOT"

# T-PG-OMIT-OLD-PEER
drop_destination
if docker pull -q "$OLD_IMAGE" >/dev/null 2>&1; then
  RUST_BACKUP_PASSWORD="$RB_PG_PASSWORD" "$BIN" postgres source \
    --to "127.0.0.1:${CTRL_PORT}" --channel pg-old --no-udp --insecure \
    --host 127.0.0.1 --port "$SRC_PORT" --user postgres --database "$DATABASE" \
    --sslmode disable --omit-column public.dms_file.content_binary >"$WORK/old.src.log" 2>&1 &
  src_pid=$!
  PIDS+=("$src_pid")
  sleep 1
  OLD_RC=0
  docker run --name "$OLD" --network host -e RUST_BACKUP_PASSWORD="$RB_PG_PASSWORD" "$OLD_IMAGE" \
    postgres destination --to "127.0.0.1:${CTRL_PORT}" --channel pg-old --no-udp --insecure \
    --yes --admin --host 127.0.0.1 --port "$DST_PORT" --user postgres --sslmode disable \
    >"$WORK/old.dst.log" 2>&1 || OLD_RC=$?
  SRC_RC=0
  wait "$src_pid" || SRC_RC=$?
  if ((SRC_RC != 0 && OLD_RC != 0)) &&
    log_has "$WORK/old.dst.log" 'unknown postgres item kind partial_table' &&
    ! dst_has_database; then
    pass "T-PG-OMIT-OLD-PEER a ${OLD_IMAGE##*:} destination refuses the plan and writes nothing"
  else
    fail "T-PG-OMIT-OLD-PEER source=$SRC_RC destination=$OLD_RC"
    tail -5 "$WORK/old.src.log" "$WORK/old.dst.log" >&2 || true
  fi
else
  printf 'SKIP T-PG-OMIT-OLD-PEER: %s cannot be pulled\n' "$OLD_IMAGE"
fi

echo "T-PG-OMIT summary: ${PASS} pass, ${FAIL} fail"
((FAIL == 0))
