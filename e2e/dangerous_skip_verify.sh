#!/usr/bin/env bash
# T-DSV: `--dangerous-skip-verify`, a best-effort restore on every destination.
#
# Each module's destination meets real failures and must go past them. Every
# case checks the four promises of the flag:
#   * the run reaches its end and exits 0. Both peers report it NOT VERIFIED
#     (`status="unverified"`), never VERIFIED;
#   * every failure is listed in the destination's end-of-run report, and the
#     source's verdict counts them;
#   * nothing is removed from the destination. What was restored and what was
#     there before both stay, also when the run is cut short;
#   * the source is untouched. Its own audit runs (these are cold backups), and
#     the server's own record of what the backup sent must hold only reads (the
#     PostgreSQL log, the mongod log, the MinIO trace).
# A guard still refuses the plan, best effort or not: an existing database,
# collection or object, or a non-empty root.
#
#   T-DSV-PG-RUN       PostgreSQL 16 -> 13. The destination is older: a
#                      preflight failure, gone past. It refuses what 13 lacks:
#                      a multirange table, a NULLS NOT DISTINCT constraint, a
#                      BEGIN ATOMIC function, and pg_database_owner (the owner
#                      of 16's public schema). Every other table restores
#                      whole, its indexes too.
#   T-DSV-PG-GUARD     the same run again: the existing database refuses it.
#   T-DSV-PG-STOP      the source dies mid-load: the run stops, reported
#                      STOPPED, and the partial database stays.
#   T-DSV-PG-INT       the operator interrupts the destination mid-load
#                      (SIGINT): it stops, says it removed nothing, and the
#                      partial database stays.
#   T-DSV-PG-IMMUT     the source's rows and roles are unchanged, and its server
#                      log holds only reads by the backup role.
#   T-DSV-MONGO-RUN    the collection's validator refuses two documents (they
#                      were inserted on the source before the validator). Each
#                      is recorded alone; the rest of the collection and the
#                      other collection restore.
#   T-DSV-MONGO-GUARD  the existing collections refuse the plan.
#   T-DSV-MONGO-IMMUT  the source is unchanged; its mongod log holds only reads.
#   T-DSV-FS-RUN       files the destination cannot create are recorded. Every
#                      other file restores whole; the source tree is unchanged.
#   T-DSV-FS-GUARD     a non-empty root refuses the plan.
#   T-DSV-FS-STOP      the source dies mid-file: the partial file stays.
#   T-DSV-FS-HOT       a hot backup: a file the source cannot read is given up,
#                      because the destination restores best effort (a cold
#                      backup's audit reads every file, and refuses at once).
#   T-DSV-S3-RUN       objects the destination identity may not write are
#                      recorded, a multipart one included (its upload aborted,
#                      never left incomplete). An unexpected object
#                      in the destination prefix (a preflight failure) is gone
#                      past and kept. Every other object restores whole; the
#                      read-only source identity's trace holds only reads.
#   T-DSV-S3-GUARD     objects the bucket already holds refuse the plan.
#
# Usage: bash e2e/dangerous_skip_verify.sh [postgres|mongodb|filesystem|s3 ...]
#        (default: all four)
# Needs: docker, cargo, python3. No sudo. Relay-only (--no-udp). The
#        filesystem cases need a mode-000 directory or file to stop the
#        writer or reader, so they are skipped as root.
# Exits: 0 every case passed or was skipped, 1 otherwise.
set -euo pipefail
cd "$(dirname "$0")/.."
source e2e/lib.sh

MODULES=("$@")
((${#MODULES[@]})) || MODULES=(postgres mongodb filesystem s3)
for module in "${MODULES[@]}"; do
  case $module in
    postgres | mongodb | filesystem | s3) ;;
    *) echo "unknown module: $module (postgres, mongodb, filesystem or s3)" >&2; exit 2 ;;
  esac
done

BIN="$RB_E2E_BIN"
WORK=$(mktemp -d)
CONTAINERS=()
PIDS=()
PASS=0
FAIL=0
SKIP=0

pass() { printf 'PASS %s\n' "$1"; PASS=$((PASS + 1)); }
fail() { printf 'FAIL %s\n' "$1" >&2; FAIL=$((FAIL + 1)); }
skip() { printf 'SKIP %s\n' "$1"; SKIP=$((SKIP + 1)); }

cleanup() {
  local status=$?
  for pid in "${PIDS[@]:-}"; do kill -9 "$pid" >/dev/null 2>&1 || true; done
  for container in "${CONTAINERS[@]:-}"; do docker rm -f "$container" >/dev/null 2>&1 || true; done
  # Mode-000 fixtures: make them removable again.
  chmod -R u+rwX "$WORK" 2>/dev/null || true
  if [[ ${RUST_BACKUP_E2E_KEEP:-0} == 1 ]]; then
    echo "work directory kept: $WORK"
  else
    rm -rf "$WORK"
  fi
  exit "$status"
}
trap cleanup EXIT INT TERM

log_has() { # log pattern
  rb_strip_ansi <"$1" | grep -E "$2" >/dev/null
}

# Starts a pair in the background: the module's source with SRC_ARGS (and the
# environment assignments in SRC_ENV), then its destination with DST_ARGS (and
# DST_ENV). SRC_PID and DST_PID name it. Credentials go through the
# environment, never argv.
SRC_ARGS=() DST_ARGS=() SRC_ENV=() DST_ENV=()
start_pair() { # name module
  local name=$1 module=$2
  env ${SRC_ENV[@]+"${SRC_ENV[@]}"} "$BIN" "$module" source \
    --to "127.0.0.1:${CTRL_PORT}" --channel "dsv-$name" --no-udp --insecure \
    "${SRC_ARGS[@]}" >"$WORK/$name.src.log" 2>&1 &
  SRC_PID=$!
  PIDS+=("$SRC_PID")
  sleep 1
  env ${DST_ENV[@]+"${DST_ENV[@]}"} "$BIN" "$module" destination \
    --to "127.0.0.1:${CTRL_PORT}" --channel "dsv-$name" --no-udp --insecure --yes \
    "${DST_ARGS[@]}" >"$WORK/$name.dst.log" 2>&1 &
  DST_PID=$!
  PIDS+=("$DST_PID")
}
# A destination keeps waiting on its channel for a source that failed before
# sending a plan: it is stopped 120 s after its source ended.
wait_pair() {
  SRC_RC=0 DST_RC=0
  wait "$SRC_PID" || SRC_RC=$?
  local _attempt
  for _attempt in $(seq 1 600); do
    kill -0 "$DST_PID" 2>/dev/null || break
    sleep 0.2
  done
  if kill -0 "$DST_PID" 2>/dev/null; then
    echo "the destination outlived its source by 120 s: stopping it" >&2
    kill -TERM "$DST_PID" 2>/dev/null || true
  fi
  wait "$DST_PID" || DST_RC=$?
}
run_pair() { # name module
  start_pair "$@"
  wait_pair
}
dump_logs() { # name
  echo "--- $1: source ---" >&2
  rb_strip_ansi <"$WORK/$1.src.log" | grep -E 'ERROR|WARN|refus|COMPLETED|VERIFIED|done:|failed' | tail -15 >&2 || true
  echo "--- $1: destination ---" >&2
  rb_strip_ansi <"$WORK/$1.dst.log" | grep -E 'ERROR|WARN|refus|COMPLETED|VERIFIED|done:|failed|^ +[0-9]+\. ' | tail -30 >&2 || true
}

# Both peers completed a best-effort restore: both warned of it up front,
# exit 0, NOT VERIFIED and `status="unverified"` on both, never VERIFIED, and
# a report on the destination whose failures the source's verdict counts.
completed_unverified() { # name
  local src="$WORK/$1.src.log" dst="$WORK/$1.dst.log"
  ((SRC_RC == 0 && DST_RC == 0)) &&
    log_has "$src" 'BACKUP COMPLETED — NOT VERIFIED' &&
    log_has "$dst" 'DANGEROUS: --dangerous-skip-verify: this restore is best effort' &&
    log_has "$src" 'the destination restores best effort \(--dangerous-skip-verify\)' &&
    log_has "$dst" 'RESTORE COMPLETED — NOT VERIFIED' &&
    log_has "$dst" 'BEST-EFFORT RESTORE REPORT \(--dangerous-skip-verify\): run completed, NOT VERIFIED' &&
    log_has "$src" 'status="unverified"' &&
    log_has "$dst" 'status="unverified"' &&
    log_has "$src" 'failures: [1-9]' &&
    ! log_has "$src" '(BACKUP|RESTORE) VERIFIED' &&
    ! log_has "$dst" '(BACKUP|RESTORE) VERIFIED'
}
# The destination's end-of-run report lists a failure matching `pattern`.
reported() { # name pattern
  rb_strip_ansi <"$WORK/$1.dst.log" |
    sed -n '/BEST-EFFORT RESTORE REPORT/,$p' | grep -E "^ +[0-9]+\. .*$2" >/dev/null
}
# How many failures the destination's end-of-run report lists.
report_count() { # name
  rb_strip_ansi <"$WORK/$1.dst.log" |
    sed -n '/BEST-EFFORT RESTORE REPORT/,$p' | grep -cE '^ +[0-9]+\. ' || true
}
# A guard refused the plan: the destination exits 3 and names the check.
guard_refused() { # name check-pattern
  ((DST_RC == 3 && SRC_RC != 0)) && log_has "$WORK/$1.dst.log" "$2"
}

rb_build_release
CTRL_PORT=$(rb_free_port)
"$BIN" server --bind-addr 127.0.0.1 --control-port "$CTRL_PORT" >"$WORK/server.log" 2>&1 &
PIDS+=("$!")
sleep 1

# --- PostgreSQL ----------------------------------------------------------------
t_postgres() {
  local source_major=16 destination_major=13
  local psrc=rb-dsv-pg-src-$$ pdst=rb-dsv-pg-dst-$$
  local src_port dst_port
  src_port=$(rb_free_port)
  dst_port=$(rb_free_port)
  CONTAINERS+=("$psrc" "$pdst")
  rb_pg_start "$psrc" "${RB_PG_IMAGE_REPO:-postgres}:${source_major}-alpine" "$src_port" || return 1
  rb_pg_start "$pdst" "${RB_PG_IMAGE_REPO:-postgres}:${destination_major}-alpine" "$dst_port" || return 1
  src_sql() { docker exec "$psrc" psql -U postgres -v ON_ERROR_STOP=1 -qtAX -d "${2:-app}" -c "$1"; }
  dst_sql() { docker exec "$pdst" psql -U postgres -v ON_ERROR_STOP=1 -qtAX -d "${2:-app}" -c "$1"; }
  dst_has_app() { [[ $(dst_sql "SELECT count(*) FROM pg_database WHERE datname = 'app'" postgres) == 1 ]]; }

  echo "seeding PostgreSQL ${source_major} (destination: ${destination_major})"
  # The backup runs as a role of its own, so the server log can show that it
  # alone sent nothing but reads.
  src_sql "CREATE ROLE rb_backup SUPERUSER LOGIN PASSWORD '${RB_PG_PASSWORD}'" postgres
  src_sql "CREATE ROLE app_reader NOLOGIN" postgres
  src_sql "CREATE DATABASE app" postgres
  src_sql "CREATE TABLE kept (id int PRIMARY KEY, body text NOT NULL)"
  src_sql "INSERT INTO kept SELECT g, 'row ' || g FROM generate_series(1, 2000) g"
  src_sql "CREATE INDEX kept_body ON kept (body)"
  src_sql "CREATE TABLE ranges (id int PRIMARY KEY, span int4multirange)"
  src_sql "INSERT INTO ranges SELECT g, int4multirange(int4range(g, g + 5)) FROM generate_series(1, 10) g"
  src_sql "CREATE TABLE codes (id int PRIMARY KEY, code text, CONSTRAINT codes_code_key UNIQUE NULLS NOT DISTINCT (code))"
  src_sql "INSERT INTO codes SELECT g, 'c' || g FROM generate_series(1, 30) g"
  src_sql "CREATE FUNCTION answer() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 42; END"
  # ~4 MiB, so a throttled load lasts long enough to cut it short.
  src_sql "CREATE TABLE blob (id int PRIMARY KEY, payload text)"
  src_sql "INSERT INTO blob SELECT g, (SELECT string_agg(md5(g || ':' || i), '') FROM generate_series(1, 32) i)
           FROM generate_series(1, 4000) g"
  src_sql "VACUUM ANALYZE"

  local state_sql="SELECT md5(concat_ws('|',
      (SELECT string_agg(id || body, ',' ORDER BY id) FROM kept),
      (SELECT string_agg(id || span::text, ',' ORDER BY id) FROM ranges),
      (SELECT string_agg(id || code, ',' ORDER BY id) FROM codes),
      (SELECT string_agg(id || payload, ',' ORDER BY id) FROM blob),
      (SELECT string_agg(rolname || rolsuper::text, ',' ORDER BY rolname) FROM pg_roles)))"
  local source_before kept_digest
  source_before=$(src_sql "$state_sql")
  kept_digest=$(src_sql "SELECT md5(string_agg(id || body, ',' ORDER BY id)) FROM kept")
  local since
  since=$(date -u +%Y-%m-%dT%H:%M:%S)

  SRC_ENV=("RUST_BACKUP_PASSWORD=$RB_PG_PASSWORD")
  DST_ENV=("RUST_BACKUP_PASSWORD=$RB_PG_PASSWORD")
  SRC_ARGS=(--host 127.0.0.1 --port "$src_port" --user rb_backup --database app --sslmode disable)
  DST_ARGS=(--host 127.0.0.1 --port "$dst_port" --user postgres --sslmode disable --admin
    --dangerous-skip-verify)

  # T-DSV-PG-RUN
  run_pair pg-run postgres
  local kept_restored codes_restored
  kept_restored=$(dst_sql "SELECT md5(string_agg(id || body, ',' ORDER BY id)) FROM kept" || true)
  codes_restored=$(dst_sql "SELECT count(*) FROM codes" || true)
  if completed_unverified pg-run &&
    reported pg-run 'server.?version' &&
    reported pg-run 'ranges' &&
    reported pg-run 'codes_code_key' &&
    reported pg-run 'answer' &&
    reported pg-run 'pg_database_owner' &&
    [[ $kept_restored == "$kept_digest" && $codes_restored == 30 ]] &&
    [[ $(dst_sql "SELECT count(*) FROM pg_indexes WHERE indexname IN ('kept_pkey', 'kept_body')" || true) == 2 ]] &&
    [[ $(dst_sql "SELECT count(*) FROM pg_roles WHERE rolname IN ('app_reader', 'rb_backup')" postgres || true) == 2 ]] &&
    [[ $(dst_sql "SELECT count(*) FROM blob" || true) == 4000 ]]; then
    pass "T-DSV-PG-RUN ${source_major} -> ${destination_major}: every refused object reported, every other table whole, exit 0, NOT VERIFIED"
  else
    fail "T-DSV-PG-RUN source=$SRC_RC destination=$DST_RC kept=$kept_restored codes=$codes_restored"
    dump_logs pg-run
    echo "--- pg-run: destination server ---" >&2
    docker logs --tail 40 "$pdst" 2>&1 | grep -vE '\|LOG: +(statement|execute|connection)' >&2 || true
  fi

  # T-DSV-PG-GUARD
  run_pair pg-guard postgres
  if guard_refused pg-guard 'database:app' &&
    [[ $(dst_sql "SELECT count(*) FROM kept" || true) == 2000 ]]; then
    pass "T-DSV-PG-GUARD an existing database refuses the plan; the destination is untouched"
  else
    fail "T-DSV-PG-GUARD source=$SRC_RC destination=$DST_RC"
    dump_logs pg-guard
  fi

  # T-DSV-PG-STOP
  dst_sql "DROP DATABASE app" postgres
  SRC_ARGS+=(--max-rate 200000)
  start_pair pg-stop postgres
  local _attempt
  for _attempt in $(seq 1 300); do
    dst_has_app && break
    sleep 0.2
  done
  sleep 3
  kill -9 "$SRC_PID" 2>/dev/null || true
  wait_pair
  if ((DST_RC != 0)) && dst_has_app &&
    log_has "$WORK/pg-stop.dst.log" 'BEST-EFFORT RESTORE REPORT \(--dangerous-skip-verify\): run STOPPED, NOT VERIFIED' &&
    log_has "$WORK/pg-stop.dst.log" 'STOPPED' &&
    ! log_has "$WORK/pg-stop.dst.log" 'removed the (partially restored )?database'; then
    pass "T-DSV-PG-STOP a source that dies mid-load stops the run; the partial database stays"
  else
    fail "T-DSV-PG-STOP destination=$DST_RC database=$(dst_has_app && echo kept || echo gone)"
    dump_logs pg-stop
  fi

  # T-DSV-PG-INT: the operator interrupts the destination mid-load.
  dst_sql "DROP DATABASE app" postgres
  start_pair pg-int postgres
  for _attempt in $(seq 1 300); do
    dst_has_app && break
    sleep 0.2
  done
  sleep 3
  kill -INT "$DST_PID" 2>/dev/null || true
  wait_pair
  if ((DST_RC != 0)) && dst_has_app &&
    log_has "$WORK/pg-int.dst.log" 'interrupted by SIGINT.*removed nothing it wrote: the destination keeps an INCOMPLETE copy' &&
    ! log_has "$WORK/pg-int.dst.log" 'removed the (partially restored )?database'; then
    pass "T-DSV-PG-INT an interrupted destination stops and says so; the partial database stays"
  else
    fail "T-DSV-PG-INT destination=$DST_RC database=$(dst_has_app && echo kept || echo gone)"
    dump_logs pg-int
  fi

  # T-DSV-PG-IMMUT
  if [[ $(src_sql "$state_sql") == "$source_before" ]] &&
    rb_pg_assert_readonly_log "$psrc" rb_backup "$since" >"$WORK/pg.readonly" 2>&1; then
    pass "T-DSV-PG-IMMUT the source is unchanged; its server log holds only reads by the backup role"
  else
    fail "T-DSV-PG-IMMUT"
    cat "$WORK/pg.readonly" >&2
  fi
  docker rm -f "$psrc" "$pdst" >/dev/null 2>&1 || true
}

# --- MongoDB -------------------------------------------------------------------
t_mongodb() {
  local image=${RB_DSV_MONGO_IMAGE:-mongo:7.0}
  local msrc=rb-dsv-mongo-src-$$ mdst=rb-dsv-mongo-dst-$$
  local src_port dst_port _attempt
  src_port=$(rb_free_port)
  dst_port=$(rb_free_port)
  CONTAINERS+=("$msrc" "$mdst")
  # `--profile 0 --slowms 0` logs every command without writing a profile:
  # the mongod log is the record of what the backup sent.
  docker run -d --name "$msrc" -p "${src_port}:27017" "$image" --profile 0 --slowms 0 >/dev/null
  docker run -d --name "$mdst" -p "${dst_port}:27017" "$image" >/dev/null
  mongo_js() { docker exec "$1" mongosh --quiet "$2" --eval "$3"; }
  for container in "$msrc" "$mdst"; do
    for _attempt in $(seq 1 90); do
      mongo_js "$container" admin 'db.adminCommand({ ping: 1 })' >/dev/null 2>&1 && break
      sleep 1
    done
  done

  echo "seeding MongoDB ($image)"
  # Two documents break the validator added after them: the server refuses
  # them on any insert, and only them.
  mongo_js "$msrc" appdb '
    const people = [];
    for (let i = 1; i <= 25; i++) people.push({ _id: i, name: "person " + i, age: i });
    people[9].age = "ten";
    people[19].age = "twenty";
    db.people.insertMany(people);
    db.runCommand({ collMod: "people", validationLevel: "strict", validationAction: "error",
      validator: { $jsonSchema: { bsonType: "object", required: ["age"],
                                  properties: { age: { bsonType: "number" } } } } });
    const places = [];
    for (let i = 1; i <= 40; i++) places.push({ _id: i, name: "place " + i });
    db.places.insertMany(places);
    db.places.createIndex({ name: 1 });' >/dev/null
  local state_js='EJSON.stringify([db.getCollectionInfos(), db.people.find().sort({ _id: 1 }).toArray(),
    db.places.find().sort({ _id: 1 }).toArray(), db.places.getIndexes()])'
  local source_before since
  source_before=$(mongo_js "$msrc" appdb "$state_js")
  since=$(date -u +%Y-%m-%dT%H:%M:%S)

  SRC_ENV=() DST_ENV=()
  SRC_ARGS=(--host 127.0.0.1 --port "$src_port" --database appdb)
  DST_ARGS=(--host 127.0.0.1 --port "$dst_port" --dangerous-skip-verify)

  # T-DSV-MONGO-RUN
  run_pair mongo-run mongodb
  local people places index
  people=$(mongo_js "$mdst" appdb 'db.people.find({}, { _id: 1 }).sort({ _id: 1 }).toArray().map(d => d._id).join(",")' || true)
  places=$(mongo_js "$mdst" appdb 'db.places.countDocuments()' || true)
  index=$(mongo_js "$mdst" appdb 'db.places.getIndexes().map(i => i.name).sort().join(",")' || true)
  local expected_people
  expected_people=$(seq -s, 1 25 | sed -E 's/(^|,)10,/\1/; s/,20,/,/')
  if completed_unverified mongo-run &&
    [[ $(report_count mongo-run) == 2 ]] &&
    reported mongo-run 'document _id=10 into appdb\.people: Document failed validation' &&
    reported mongo-run 'document _id=20 into appdb\.people: Document failed validation' &&
    [[ $people == "$expected_people" && $places == 40 && $index == "_id_,name_1" ]]; then
    pass "T-DSV-MONGO-RUN each refused document reported alone; the rest of the collection and the other collection restored; exit 0, NOT VERIFIED"
  else
    fail "T-DSV-MONGO-RUN source=$SRC_RC destination=$DST_RC people=$people places=$places indexes=$index"
    dump_logs mongo-run
  fi

  # T-DSV-MONGO-GUARD
  run_pair mongo-guard mongodb
  if guard_refused mongo-guard 'collection:appdb\.(people|places)' &&
    [[ $(mongo_js "$mdst" appdb 'db.people.countDocuments()' || true) == 23 ]]; then
    pass "T-DSV-MONGO-GUARD existing collections refuse the plan; the destination is untouched"
  else
    fail "T-DSV-MONGO-GUARD source=$SRC_RC destination=$DST_RC"
    dump_logs mongo-guard
  fi

  # T-DSV-MONGO-IMMUT
  if [[ $(mongo_js "$msrc" appdb "$state_js") == "$source_before" ]] &&
    rb_mongo_assert_readonly_log "$msrc" "$since" >"$WORK/mongo.readonly" 2>&1; then
    pass "T-DSV-MONGO-IMMUT the source is unchanged; its mongod log holds only reads"
  else
    fail "T-DSV-MONGO-IMMUT"
    cat "$WORK/mongo.readonly" >&2
  fi
  docker rm -f "$msrc" "$mdst" >/dev/null 2>&1 || true
}

# --- filesystem ----------------------------------------------------------------
t_filesystem() {
  if ((EUID == 0)); then
    skip "T-DSV-FS-* root writes into a mode-555 directory and reads a mode-000 file: run as an unprivileged user"
    return 0
  fi
  local src="$WORK/fs-src" dst="$WORK/fs-dst" stopped="$WORK/fs-stop" hot="$WORK/fs-hot" _attempt
  mkdir -p "$src/a" "$src/b" "$src/c" "$src/d"
  head -c $((3 * 1024 * 1024)) /dev/urandom >"$src/a/big.bin"
  printf 'after\n' >"$src/b/after.txt"
  printf 'other\n' >"$src/b/other.txt"
  printf 'secret\n' >"$src/c/locked.txt"
  printf 'plain\n' >"$src/d/plain.txt"
  # What the tree is, without reading the locked file.
  manifest() { # root
    (cd "$1" && find . -printf '%P|%y|%m|%s|%T@\n' | LC_ALL=C sort &&
      find . -type f -perm -u+r -exec sha256sum {} + | LC_ALL=C sort)
  }
  local source_before
  source_before=$(manifest "$src")

  SRC_ENV=() DST_ENV=()
  # One carrier keeps the files in plan order: a/ streams before b/.
  SRC_ARGS=(--root "$src" --carriers 1 --max-rate 600000)
  DST_ARGS=(--root "$dst" --dangerous-skip-verify)

  # T-DSV-FS-RUN: while a/big.bin streams, b/ stops being writable, so its
  # two files cannot be created. The restore puts b/'s own mode back at the
  # end, from the plan.
  start_pair fs-run filesystem
  for _attempt in $(seq 1 300); do
    [[ -d $dst/b && -e $dst/a/big.bin ]] && break
    sleep 0.1
  done
  chmod 0555 "$dst/b" 2>/dev/null || true
  wait_pair
  if completed_unverified fs-run &&
    [[ $(report_count fs-run) == 2 ]] &&
    reported fs-run 'b/after\.txt' &&
    reported fs-run 'b/other\.txt' &&
    cmp -s "$src/a/big.bin" "$dst/a/big.bin" &&
    cmp -s "$src/c/locked.txt" "$dst/c/locked.txt" &&
    cmp -s "$src/d/plain.txt" "$dst/d/plain.txt" &&
    [[ ! -e $dst/b/after.txt && ! -e $dst/b/other.txt ]] &&
    [[ $(manifest "$src") == "$source_before" ]]; then
    pass "T-DSV-FS-RUN two files the destination cannot create reported; every other file whole; source unchanged; exit 0, NOT VERIFIED"
  else
    fail "T-DSV-FS-RUN source=$SRC_RC destination=$DST_RC"
    dump_logs fs-run
  fi

  # T-DSV-FS-GUARD
  local restored
  restored=$(manifest "$dst")
  run_pair fs-guard filesystem
  if guard_refused fs-guard 'destination-empty' && [[ $(manifest "$dst") == "$restored" ]]; then
    pass "T-DSV-FS-GUARD a non-empty root refuses the plan; the destination is untouched"
  else
    fail "T-DSV-FS-GUARD source=$SRC_RC destination=$DST_RC"
    dump_logs fs-guard
  fi

  # T-DSV-FS-STOP
  SRC_ARGS=(--root "$src" --carriers 1 --max-rate 300000)
  DST_ARGS=(--root "$stopped" --dangerous-skip-verify)
  start_pair fs-stop filesystem
  for _attempt in $(seq 1 300); do
    [[ -s $stopped/a/big.bin ]] && break
    sleep 0.1
  done
  sleep 1
  kill -9 "$SRC_PID" 2>/dev/null || true
  wait_pair
  local partial
  partial=$(stat -c %s "$stopped/a/big.bin" 2>/dev/null || echo 0)
  if ((DST_RC != 0 && partial > 0 && partial < 3 * 1024 * 1024)) &&
    log_has "$WORK/fs-stop.dst.log" 'BEST-EFFORT RESTORE REPORT \(--dangerous-skip-verify\): run STOPPED, NOT VERIFIED' &&
    [[ $(manifest "$src") == "$source_before" ]]; then
    pass "T-DSV-FS-STOP a source that dies mid-file stops the run; the partial file (${partial} bytes) stays"
  else
    fail "T-DSV-FS-STOP destination=$DST_RC partial=$partial"
    dump_logs fs-stop
  fi

  # T-DSV-FS-HOT: no audit, so the source meets the unreadable file only when
  # it reads it, and gives it up for a best-effort destination. The
  # destination accepts the hot plan without --hot-backup of its own.
  chmod 000 "$src/c/locked.txt"
  source_before=$(manifest "$src")
  SRC_ARGS=(--root "$src" --hot-backup)
  DST_ARGS=(--root "$hot" --dangerous-skip-verify)
  run_pair fs-hot filesystem
  if completed_unverified fs-hot &&
    [[ $(report_count fs-hot) == 1 ]] &&
    reported fs-hot 'c/locked\.txt.*could not be read' &&
    cmp -s "$src/a/big.bin" "$hot/a/big.bin" &&
    cmp -s "$src/b/after.txt" "$hot/b/after.txt" &&
    [[ ! -e $hot/c/locked.txt ]] &&
    [[ $(manifest "$src") == "$source_before" ]]; then
    pass "T-DSV-FS-HOT an unreadable source file is given up and reported; every other file whole; source unchanged; exit 0, NOT VERIFIED"
  else
    fail "T-DSV-FS-HOT source=$SRC_RC destination=$DST_RC"
    dump_logs fs-hot
  fi
}

# --- S3 (MinIO) ----------------------------------------------------------------
t_s3() {
  local ssrc=rb-dsv-s3-src-$$ sdst=rb-dsv-s3-dst-$$ trace=rb-dsv-s3-trace-$$
  local src_port dst_port _attempt
  src_port=$(rb_free_port)
  dst_port=$(rb_free_port)
  CONTAINERS+=("$ssrc" "$sdst" "$trace")
  for pair in "$ssrc:$src_port" "$sdst:$dst_port"; do
    docker run -d --name "${pair%%:*}" -p "${pair##*:}:9000" -e MINIO_ROOT_USER=minioadmin \
      -e MINIO_ROOT_PASSWORD=minioadmin "$RB_MINIO_IMAGE" server /data >/dev/null
  done
  for _attempt in $(seq 1 60); do
    curl -fsS "http://127.0.0.1:${src_port}/minio/health/live" >/dev/null 2>&1 &&
      curl -fsS "http://127.0.0.1:${dst_port}/minio/health/live" >/dev/null 2>&1 && break
    sleep 1
  done
  local seed="$WORK/s3-seed"
  mkdir -p "$seed/in/docs" "$seed/in/blocked" "$seed/other"
  printf 'a\n' >"$seed/in/docs/a.txt"
  printf 'b\n' >"$seed/in/docs/b.txt"
  printf 'c\n' >"$seed/in/blocked/c.txt"
  printf 'd\n' >"$seed/in/blocked/d.txt"
  # Larger than one part: a multipart upload the destination may not write.
  head -c $((12 * 1024 * 1024)) /dev/urandom >"$seed/in/large.bin"
  printf 'unexpected\n' >"$seed/other/extra.txt"
  printf 'keep\n' >"$seed/other/keep.txt"
  mc() {
    docker run --rm --network host -v "$seed:/seed:ro" --entrypoint /bin/sh "$RB_MINIO_IMAGE" -c \
      "mc alias set src http://127.0.0.1:${src_port} minioadmin minioadmin >/dev/null &&
       mc alias set dst http://127.0.0.1:${dst_port} minioadmin minioadmin >/dev/null && mc \"\$@\"" sh "$@"
  }
  mc mb src/source dst/destination >/dev/null
  mc cp --recursive /seed/in/ src/source/in/ >/dev/null
  # In the destination prefix but not in the plan: a preflight failure, gone
  # past, and kept. Outside the prefix: never looked at, and kept.
  mc cp /seed/other/extra.txt dst/destination/out/extra.txt >/dev/null
  mc cp /seed/other/keep.txt dst/destination/elsewhere/keep.txt >/dev/null
  # The source reads with the least-privilege policy: it has no write right
  # at all. The destination may write anything but out/blocked/ and
  # out/large.bin.
  rb_minio_readonly_policy source >"$seed/source-policy.json"
  cat >"$seed/destination-policy.json" <<'JSON'
{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow", "Action": ["s3:*"],
     "Resource": ["arn:aws:s3:::destination", "arn:aws:s3:::destination/*"]},
    {"Effect": "Deny", "Action": ["s3:PutObject"],
     "Resource": ["arn:aws:s3:::destination/out/blocked/*", "arn:aws:s3:::destination/out/large.bin"]}
  ]
}
JSON
  mc admin user add src rb-ro rb-ro-secret-key >/dev/null
  mc admin policy create src rb-readonly /seed/source-policy.json >/dev/null
  mc admin policy attach src rb-readonly --user rb-ro >/dev/null
  mc admin user add dst rb-dst rb-dst-secret-key >/dev/null
  mc admin policy create dst rb-restore /seed/destination-policy.json >/dev/null
  mc admin policy attach dst rb-restore --user rb-dst >/dev/null
  local source_before
  source_before=$(mc ls --recursive --json src/source | LC_ALL=C sort)

  docker run -d --name "$trace" --network host --entrypoint /bin/sh "$RB_MINIO_IMAGE" -c \
    "mc alias set src http://127.0.0.1:${src_port} minioadmin minioadmin >/dev/null && mc admin trace --json src" >/dev/null
  sleep 2

  SRC_ENV=(RUST_BACKUP_ACCESS_KEY=rb-ro RUST_BACKUP_SECRET_KEY=rb-ro-secret-key)
  DST_ENV=(RUST_BACKUP_ACCESS_KEY=rb-dst RUST_BACKUP_SECRET_KEY=rb-dst-secret-key)
  SRC_ARGS=(--bucket source --prefix in/ --endpoint "http://127.0.0.1:${src_port}" --path-style)
  DST_ARGS=(--bucket destination --prefix out/ --endpoint "http://127.0.0.1:${dst_port}" --path-style
    --dangerous-skip-verify)

  # T-DSV-S3-RUN
  run_pair s3-run s3
  docker stop "$trace" >/dev/null 2>&1 || true
  docker logs "$trace" >"$WORK/s3.trace" 2>/dev/null || true
  local restored_a restored_b listing
  restored_a=$(mc cat dst/destination/out/docs/a.txt 2>/dev/null || true)
  restored_b=$(mc cat dst/destination/out/docs/b.txt 2>/dev/null || true)
  listing=$(mc ls --recursive dst/destination | awk '{print $NF}' | LC_ALL=C sort | paste -sd, -)
  local readonly_ok=1
  rb_minio_assert_readonly_trace "$WORK/s3.trace" >"$WORK/s3.readonly" 2>&1 || readonly_ok=0
  if completed_unverified s3-run &&
    reported s3-run 'blocked/c\.txt' &&
    reported s3-run 'blocked/d\.txt' &&
    reported s3-run 'large\.bin' &&
    reported s3-run 'destination-scope' &&
    [[ $restored_a == a && $restored_b == b ]] &&
    [[ $listing == "elsewhere/keep.txt,out/docs/a.txt,out/docs/b.txt,out/extra.txt" ]] &&
    [[ -z $(mc ls --incomplete --recursive dst/destination 2>/dev/null) ]] &&
    [[ $(mc ls --recursive --json src/source | LC_ALL=C sort) == "$source_before" ]] &&
    ((readonly_ok == 1)); then
    pass "T-DSV-S3-RUN refused objects (a multipart one too) and the unexpected object reported; the rest whole, nothing removed; source unchanged, its trace only reads; exit 0, NOT VERIFIED"
  else
    fail "T-DSV-S3-RUN source=$SRC_RC destination=$DST_RC listing=$listing readonly=$readonly_ok"
    cat "$WORK/s3.readonly" >&2
    dump_logs s3-run
  fi

  # T-DSV-S3-GUARD
  run_pair s3-guard s3
  if guard_refused s3-guard 'object-collisions' &&
    [[ $(mc ls --recursive dst/destination | awk '{print $NF}' | LC_ALL=C sort | paste -sd, -) == "$listing" ]]; then
    pass "T-DSV-S3-GUARD objects the bucket holds refuse the plan; the destination is untouched"
  else
    fail "T-DSV-S3-GUARD source=$SRC_RC destination=$DST_RC"
    dump_logs s3-guard
  fi
  docker rm -f "$ssrc" "$sdst" "$trace" >/dev/null 2>&1 || true
}

for module in "${MODULES[@]}"; do
  echo "================  ${module}  ================"
  "t_${module}"
done

echo "T-DSV summary: ${PASS} pass, ${FAIL} fail, ${SKIP} skip"
((FAIL == 0))
