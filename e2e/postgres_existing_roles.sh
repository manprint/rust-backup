#!/usr/bin/env bash
# T-PG-ROLES: a restore into a cluster that already has the plan's roles, and
# what a restore that is not certified leaves behind.
#
# The destination is the container an operator starts for a restore:
# `docker run -e POSTGRES_USER=odoo -e POSTGRES_PASSWORD=odoo -e
# POSTGRES_DB=postgres postgres:<major>`, so `odoo` is its bootstrap superuser
# — holding REPLICATION and BYPASSRLS — and the account the restore runs as.
# The source's `odoo` is `createuser -s odoo`: a superuser without either. The
# destination also has two other roles of the plan, each differing from the
# source in attributes, settings, comment and memberships. The source's `odoo`
# and its database carry the settings that would stop a restore that copied
# them onto its own sessions (`default_transaction_read_only=on`, `role`,
# `lock_timeout`, `idle_in_transaction_session_timeout`, and from 17 on
# `transaction_timeout`).
#
#   T-PG-ROLES-PLAN       the preflight names each role that exists and what it
#                         is given.
#   T-PG-ROLES-ALIGN      both peers verify with no role deviation; every plan
#                         role and membership on the destination reads as the
#                         source's; the source is untouched and its server log
#                         holds only reads by the backup role.
#   T-PG-UNCERT-DROP      the source changes mid-transfer: the destination
#                         removes the database it created.
#   T-PG-UNCERT-KEEP      the same with --keep-uncertified: the database stays,
#                         open to connections, named in an ERROR line; the run
#                         still fails.
#   T-PG-UNCERT-PARTIAL   the source dies mid-load with --keep-uncertified: the
#                         partial database stays, named as INCOMPLETE.
#   T-PG-ROLES-KEPT       the source's `odoo` is NOSUPERUSER: the bootstrap
#                         superuser keeps SUPERUSER, both peers verify, and the
#                         kept attribute is a named deviation on both.
#
# Usage: bash e2e/postgres_existing_roles.sh [MAJOR [DEST_MAJOR]]
#        (default: 16; the destination runs MAJOR too unless DEST_MAJOR is given)
# Needs: docker, cargo. No sudo. Relay-only (--no-udp).
# Exits: 0 every case passed, 1 otherwise.
set -euo pipefail
cd "$(dirname "$0")/.."
source e2e/lib.sh

MAJOR=${1:-16}
DEST_MAJOR=${2:-$MAJOR}
IMAGE="${RB_PG_IMAGE_REPO:-postgres}:${MAJOR}-alpine"
DEST_IMAGE="${RB_PG_IMAGE_REPO:-postgres}:${DEST_MAJOR}-alpine"
DATABASE=app
BIN="$RB_E2E_BIN"
WORK=$(mktemp -d)
SRC=rb-pg-roles-src-$$
DST=rb-pg-roles-dst-$$
DST_PASSWORD=odoo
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

# The harness's own sessions override what the restore copies onto `odoo` and
# onto the database, exactly as the tool's do.
HARNESS_OPTIONS='-c default_transaction_read_only=off -c role=none -c lock_timeout=0 -c idle_in_transaction_session_timeout=0 -c TimeZone=UTC'
SRC_OPTIONS=$HARNESS_OPTIONS DST_OPTIONS=$HARNESS_OPTIONS
((MAJOR >= 17)) && SRC_OPTIONS+=' -c transaction_timeout=0'
((DEST_MAJOR >= 17)) && DST_OPTIONS+=' -c transaction_timeout=0'
src_sql() { # sql [database]
  docker exec -e PGOPTIONS="$SRC_OPTIONS" "$SRC" \
    psql -U postgres -v ON_ERROR_STOP=1 -qtAX -d "${2:-$DATABASE}" -c "$1"
}
dst_sql() { # sql [database]
  docker exec -e PGOPTIONS="$DST_OPTIONS" "$DST" \
    psql -U odoo -v ON_ERROR_STOP=1 -qtAX -d "${2:-$DATABASE}" -c "$1"
}
dst_has_database() {
  [[ $(dst_sql "SELECT count(*) FROM pg_database WHERE datname = '${DATABASE}'" postgres) == 1 ]]
}
drop_destination() {
  dst_sql "DROP DATABASE IF EXISTS ${DATABASE}" postgres
}
log_has() { # log pattern
  rb_strip_ansi <"$1" | grep -E "$2" >/dev/null
}

# What a role is, and what it is a member of, as text both clusters render the
# same way.
ROLES_SQL="SELECT string_agg(concat_ws('|', rolname, rolsuper, rolcreatedb, rolcreaterole,
             rolinherit, rolcanlogin, rolreplication, rolbypassrls, rolconnlimit,
             coalesce(nullif(rolvaliduntil::text, 'infinity'), 'none'), array_to_string(rolconfig, ','),
             coalesce(shobj_description(oid, 'pg_authid'), 'none')), E'\\n' ORDER BY rolname)
           FROM pg_roles WHERE rolname IN ('odoo', 'odoo_readers', 'app_user', 'rb_backup')"
MEMBERS_SQL="SELECT coalesce(string_agg(g.rolname || '>' || m.rolname || ':' || am.admin_option,
             ',' ORDER BY g.rolname, m.rolname), 'none')
           FROM pg_auth_members am JOIN pg_roles g ON g.oid = am.roleid
           JOIN pg_roles m ON m.oid = am.member
           WHERE g.rolname IN ('odoo', 'odoo_readers', 'app_user', 'rb_backup')
             AND m.rolname IN ('odoo', 'odoo_readers', 'app_user', 'rb_backup')"

# The container of the incident: its bootstrap superuser is `odoo`.
start_odoo_destination() { # name image port
  local name=$1 image=$2 port=$3 _attempt
  docker run -d --name "$name" -e POSTGRES_USER=odoo -e POSTGRES_PASSWORD="$DST_PASSWORD" \
    -e POSTGRES_DB=postgres -p "${port}:5432" --shm-size=256m "$image" >/dev/null
  for _attempt in $(seq 1 240); do
    if docker exec "$name" pg_isready -h 127.0.0.1 -p 5432 -U odoo -d postgres >/dev/null 2>&1 &&
      docker exec "$name" psql -h 127.0.0.1 -U odoo -d postgres -tAc 'SELECT 1' >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "FAIL: $name ($image) not ready after 240s" >&2
  return 1
}

rb_build_release

SRC_PORT=$(rb_free_port)
DST_PORT=$(rb_free_port)
CTRL_PORT=$(rb_free_port)
rb_pg_start "$SRC" "$IMAGE" "$SRC_PORT" || exit 1
start_odoo_destination "$DST" "$DEST_IMAGE" "$DST_PORT" || exit 1

echo "seeding the source (PostgreSQL ${MAJOR} -> ${DEST_MAJOR})"
# The backup runs as a role of its own, so the server log can show that it
# alone sent nothing but reads.
src_sql "CREATE ROLE rb_backup SUPERUSER LOGIN PASSWORD '${RB_PG_PASSWORD}'" postgres
docker exec "$SRC" createuser -U postgres -s odoo
src_sql "COMMENT ON ROLE odoo IS 'odoo application'" postgres
src_sql "CREATE ROLE odoo_readers NOLOGIN" postgres
src_sql "COMMENT ON ROLE odoo_readers IS 'read-only group'" postgres
src_sql "GRANT odoo_readers TO odoo" postgres
src_sql "CREATE ROLE app_user LOGIN NOINHERIT CONNECTION LIMIT 5 VALID UNTIL '2099-01-01 00:00:00+00' PASSWORD 'app'" postgres
src_sql "ALTER ROLE app_user SET search_path = app, public" postgres
src_sql "CREATE DATABASE ${DATABASE} OWNER odoo" postgres
src_sql "CREATE TABLE note (id int PRIMARY KEY, body text)"
src_sql "INSERT INTO note SELECT g, 'note ' || g FROM generate_series(1, 50) g"
src_sql "GRANT SELECT ON note TO odoo_readers"
# ~4 MiB, so a throttled transfer lasts long enough to act during it.
src_sql "CREATE TABLE blob (id int PRIMARY KEY, payload text)"
src_sql "INSERT INTO blob SELECT g, (SELECT string_agg(md5(g || ':' || i), '') FROM generate_series(1, 32) i)
         FROM generate_series(1, 4000) g"
# Settings a restore copies, and that would stop its own sessions.
src_sql "ALTER ROLE odoo SET default_transaction_read_only = on" postgres
src_sql "ALTER ROLE odoo SET lock_timeout = '1ms'" postgres
src_sql "ALTER ROLE odoo SET idle_in_transaction_session_timeout = '1s'" postgres
src_sql "ALTER ROLE odoo SET role = 'odoo_readers'" postgres
if ((MAJOR >= 17)); then
  # Far shorter than the restore's COPY or its read-back of `blob`.
  src_sql "ALTER ROLE odoo SET transaction_timeout = '50ms'" postgres
fi
src_sql "ALTER DATABASE ${DATABASE} SET default_transaction_read_only = on" postgres
src_sql "VACUUM ANALYZE"

echo "preparing the destination's own roles"
# An expiry the source does not have: `ALTER ROLE` cannot reset it to NULL,
# only to 'infinity', which must verify as "never expires".
dst_sql "CREATE ROLE odoo_readers LOGIN CONNECTION LIMIT 3 VALID UNTIL '2001-01-01 00:00:00+00'" postgres
dst_sql "COMMENT ON ROLE odoo_readers IS 'destination only'" postgres
dst_sql "ALTER ROLE odoo_readers SET work_mem = '1MB'" postgres
dst_sql "CREATE ROLE app_user SUPERUSER LOGIN VALID UNTIL '2000-01-01 00:00:00+00'" postgres
dst_sql "GRANT odoo_readers TO app_user" postgres
dst_sql "GRANT odoo_readers TO odoo WITH ADMIN OPTION" postgres
[[ $(dst_sql "SELECT rolreplication AND rolbypassrls AND oid = 10 FROM pg_roles WHERE rolname = 'odoo'" postgres) == t ]] || {
  echo "FAIL: the destination's odoo is not the bootstrap superuser it should be" >&2
  exit 1
}

SOURCE_ROLES=$(src_sql "$ROLES_SQL" postgres)
SOURCE_MEMBERS=$(src_sql "$MEMBERS_SQL" postgres)
SOURCE_DATA=$(src_sql "SELECT md5(string_agg(id || body, ',' ORDER BY id)) FROM note")

"$BIN" server --bind-addr 127.0.0.1 --control-port "$CTRL_PORT" >"$WORK/server.log" 2>&1 &
PIDS+=("$!")
sleep 1

# Starts a pair in the background; SRC_PID and DST_PID name it.
start_pair() { # name [source args...] -- [destination args...]
  local name=$1
  shift
  local source_args=() destination_args=()
  while (($#)) && [[ $1 != -- ]]; do source_args+=("$1"); shift; done
  (($#)) && shift
  destination_args=("$@")
  RUST_BACKUP_PASSWORD="$RB_PG_PASSWORD" "$BIN" postgres source \
    --to "127.0.0.1:${CTRL_PORT}" --channel "pg-$name" --no-udp --insecure \
    --host 127.0.0.1 --port "$SRC_PORT" --user rb_backup --database "$DATABASE" \
    --sslmode disable "${source_args[@]}" >"$WORK/$name.src.log" 2>&1 &
  SRC_PID=$!
  PIDS+=("$SRC_PID")
  sleep 1
  RUST_BACKUP_PASSWORD="$DST_PASSWORD" "$BIN" postgres destination \
    --to "127.0.0.1:${CTRL_PORT}" --channel "pg-$name" --no-udp --insecure --yes --admin \
    --host 127.0.0.1 --port "$DST_PORT" --user odoo --sslmode disable \
    "${destination_args[@]}" >"$WORK/$name.dst.log" 2>&1 &
  DST_PID=$!
  PIDS+=("$DST_PID")
}
wait_pair() {
  SRC_RC=0 DST_RC=0
  wait "$SRC_PID" || SRC_RC=$?
  wait "$DST_PID" || DST_RC=$?
}
run_pair() { # name [source args...] -- [destination args...]
  start_pair "$@"
  wait_pair
}
# Waits until the destination is loading: its database exists.
wait_for_load() {
  local _attempt
  for _attempt in $(seq 1 300); do
    dst_has_database && return 0
    sleep 0.2
  done
  echo "the destination never created ${DATABASE}" >&2
  return 1
}
dump_logs() { # name
  rb_strip_ansi <"$WORK/$1.src.log" | grep -E 'ERROR|error|refus|deviation' | tail -8 >&2 || true
  rb_strip_ansi <"$WORK/$1.dst.log" | grep -E 'ERROR|error|refus|deviation' | tail -8 >&2 || true
}

# T-PG-ROLES-PLAN + T-PG-ROLES-ALIGN
SINCE=$(date -u +%Y-%m-%dT%H:%M:%S)
run_pair align --
if log_has "$WORK/align.dst.log" "'odoo' exists \(the cluster's bootstrap superuser, the account running the restore\) — will be given the source's [^\"]*NOREPLICATION, NOBYPASSRLS" &&
  log_has "$WORK/align.dst.log" "'app_user' exists — will be given the source's NOSUPERUSER, NOINHERIT" &&
  log_has "$WORK/align.dst.log" "'odoo_readers' exists — will be given the source's NOLOGIN"; then
  pass "T-PG-ROLES-PLAN the preflight names each existing role and what it is given"
else
  fail "T-PG-ROLES-PLAN"
  rb_strip_ansi <"$WORK/align.dst.log" | grep -E "role" | head -20 >&2 || true
fi
dest_roles=$(dst_sql "$ROLES_SQL" postgres || true)
dest_members=$(dst_sql "$MEMBERS_SQL" postgres || true)
dest_data=$(dst_sql "SELECT md5(string_agg(id || body, ',' ORDER BY id)) FROM note" || true)
proved=1
rb_assert_formal_verification "$WORK/align.src.log" "$WORK/align.dst.log" >/dev/null 2>&1 || proved=0
readonly_ok=1
rb_pg_assert_readonly_log "$SRC" rb_backup "$SINCE" >"$WORK/align.readonly" 2>&1 || readonly_ok=0
if ((SRC_RC == 0 && DST_RC == 0 && proved == 1 && readonly_ok == 1)) &&
  ! log_has "$WORK/align.src.log" 'deviation: role' &&
  [[ $dest_roles == "$SOURCE_ROLES" && $dest_members == "$SOURCE_MEMBERS" && $dest_data == "$SOURCE_DATA" ]] &&
  [[ $(src_sql "$ROLES_SQL" postgres) == "$SOURCE_ROLES" && $(src_sql "$MEMBERS_SQL" postgres) == "$SOURCE_MEMBERS" ]]; then
  pass "T-PG-ROLES-ALIGN verified; existing roles and memberships now read as the source's; source untouched, read-only log clean"
else
  fail "T-PG-ROLES-ALIGN source=$SRC_RC destination=$DST_RC proved=$proved readonly=$readonly_ok"
  diff <(printf '%s\n' "$SOURCE_ROLES" "$SOURCE_MEMBERS") <(printf '%s\n' "$dest_roles" "$dest_members") >&2 || true
  cat "$WORK/align.readonly" >&2
  dump_logs align
fi

# T-PG-UNCERT-DROP / -KEEP: the source changes while the transfer runs.
uncertified() { # name [destination args...]
  local name=$1
  shift
  drop_destination
  start_pair "$name" --max-rate 400000 -- "$@"
  if wait_for_load; then
    # Same row count: the load completes, and the source's post-run audit
    # catches the change after the destination's read-back — a complete copy
    # that is never certified.
    src_sql "UPDATE note SET body = body || ' (changed under the backup)' WHERE id = 1"
  fi
  wait_pair
}
uncertified uncert-drop
if ((SRC_RC == 6 && DST_RC != 0)) && ! dst_has_database &&
  log_has "$WORK/uncert-drop.dst.log" 'removed the database this run created'; then
  pass "T-PG-UNCERT-DROP a restore that is not certified removes the database it created"
else
  fail "T-PG-UNCERT-DROP source=$SRC_RC destination=$DST_RC database=$(dst_has_database && echo kept || echo gone)"
  dump_logs uncert-drop
fi

uncertified uncert-keep --keep-uncertified
if ((SRC_RC == 6 && DST_RC != 0)) && dst_has_database &&
  [[ $(dst_sql "SELECT datallowconn FROM pg_database WHERE datname = '${DATABASE}'" postgres) == t ]] &&
  [[ $(dst_sql "SELECT count(*) FROM blob") == 4000 ]] &&
  log_has "$WORK/uncert-keep.dst.log" "ERROR.*KEPT \(--keep-uncertified\).*complete but UNVERIFIED" &&
  ! log_has "$WORK/uncert-keep.dst.log" 'removed the database this run created'; then
  pass "T-PG-UNCERT-KEEP --keep-uncertified keeps the database, open and named in an ERROR line; the run still fails"
else
  fail "T-PG-UNCERT-KEEP source=$SRC_RC destination=$DST_RC database=$(dst_has_database && echo kept || echo gone)"
  dump_logs uncert-keep
fi

# T-PG-UNCERT-PARTIAL: the source dies mid-load.
drop_destination
start_pair uncert-partial --max-rate 200000 -- --keep-uncertified
if wait_for_load; then
  sleep 2
  kill -9 "$SRC_PID" 2>/dev/null || true
fi
wait_pair
if ((DST_RC != 0)) && dst_has_database &&
  log_has "$WORK/uncert-partial.dst.log" "ERROR.*KEPT \(--keep-uncertified\).*INCOMPLETE"; then
  pass "T-PG-UNCERT-PARTIAL a restore cut short keeps its partial database, named as INCOMPLETE"
else
  fail "T-PG-UNCERT-PARTIAL destination=$DST_RC database=$(dst_has_database && echo kept || echo gone)"
  dump_logs uncert-partial
fi

# T-PG-ROLES-KEPT: the source's odoo is not a superuser.
drop_destination
src_sql "ALTER ROLE odoo NOSUPERUSER" postgres
run_pair kept --
deviations=0
for log in "$WORK/kept.src.log" "$WORK/kept.dst.log"; do
  log_has "$log" 'deviation: role "odoo" keeps SUPERUSER \(source: NOSUPERUSER\): it is the account running the restore and the cluster.s bootstrap superuser' &&
    deviations=$((deviations + 1))
done
if ((SRC_RC == 0 && DST_RC == 0 && deviations == 2)) &&
  log_has "$WORK/kept.dst.log" 'RESTORE VERIFIED' &&
  [[ $(dst_sql "SELECT rolsuper FROM pg_roles WHERE rolname = 'odoo'" postgres) == t ]]; then
  pass "T-PG-ROLES-KEPT the bootstrap superuser keeps SUPERUSER; verified, with the deviation named on both peers"
else
  fail "T-PG-ROLES-KEPT source=$SRC_RC destination=$DST_RC deviations=$deviations"
  dump_logs kept
fi

echo "T-PG-ROLES summary: ${PASS} pass, ${FAIL} fail"
((FAIL == 0))
