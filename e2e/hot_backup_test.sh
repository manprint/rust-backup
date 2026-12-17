#!/usr/bin/env bash
# T-HOT: `--hot-backup` of a filesystem tree, an S3 bucket and a MongoDB
# database that keep being written for the whole run.
#
# None of the three has a snapshot. A hot backup copies every item as it is
# when it is read, and an item found removed, replaced or resized by then is
# skipped — named in the log, counted in both verification records, not in the
# copy — instead of failing the run. Each case runs a writer for the whole
# transfer, slowed with --max-rate, and cut into segments
# (RUST_BACKUP_TEST_SEGMENT_ITEMS) so every segment is planned while the
# writer works.
#
#   HOT-FS-01  filesystem hot backup under writes: both peers exit 0 with one
#              hot-backup commitment; untouched files are byte-identical; every
#              restored file is a state the source really held (the original,
#              or the original plus appended bytes); items were skipped, and
#              both peers say how many.
#   HOT-FS-02  a destination without --hot-backup refuses the plan (exit 3).
#   HOT-FS-03  the same writes under a cold backup still fail (exit 6).
#   HOT-S3-01  S3 hot backup under writes (deletes, overwrites, new objects):
#              both peers exit 0 with one commitment; every restored object is
#              the original or its rewritten version; objects were skipped.
#   HOT-S3-02  the same writes under a cold backup still fail (exit 6).
#   HOT-S3-03  HOT-S3-01 with --listing-only: the plan comes from the listing,
#              each object's headers travel in its stream; same guarantees.
#   HOT-S3-04  HOT-S3-02 with --listing-only: the listing-based audit still
#              fails the cold backup of a written bucket (exit 6).
#   HOT-MG-01  MongoDB hot backup under inserts, updates and deletes: both
#              peers exit 0 with one hot-backup commitment.
#   HOT-MG-02  the same writes under a cold backup still fail (exit 6).
#
# Usage: bash e2e/hot_backup_test.sh
# Needs: docker, cargo, python3. No sudo. Relay-only (--no-udp).
# Exits: 0 every case passed, 1 otherwise.
set -euo pipefail
cd "$(dirname "$0")/.."
source e2e/lib.sh

BIN=$RB_E2E_BIN
WORK=$(mktemp -d)
MONGO_IMAGE=${RUST_BACKUP_HOT_MONGO_IMAGE:-mongo:7.0}
MINIO=rb-hot-minio-$$
MONGO_SRC=rb-hot-mongo-src-$$
MONGO_DST=rb-hot-mongo-dst-$$
PIDS=()
PASS=0
FAIL=0

pass() { printf 'PASS %s\n' "$1"; PASS=$((PASS + 1)); }
fail() { printf 'FAIL %s\n' "$1" >&2; FAIL=$((FAIL + 1)); }

cleanup() {
  local status=$?
  for pid in "${PIDS[@]:-}"; do kill -9 "$pid" >/dev/null 2>&1 || true; done
  docker rm -f "$MINIO" "$MONGO_SRC" "$MONGO_DST" >/dev/null 2>&1 || true
  if [[ ${RUST_BACKUP_E2E_KEEP:-0} == 1 ]]; then
    echo "work directory kept: $WORK"
  else
    rm -rf "$WORK"
  fi
  exit "$status"
}
trap cleanup EXIT INT TERM

rb_build_release
CTRL_PORT=$(rb_free_port)
"$BIN" server --bind-addr 127.0.0.1 --control-port "$CTRL_PORT" >"$WORK/server.log" 2>&1 &
PIDS+=("$!")
rb_wait_tcp 127.0.0.1 "$CTRL_PORT" 100

# run_pair <case> <module> <source args...> -- <destination args...>
# Sets SRC_RC and DST_RC; logs in $WORK/<case>.{src,dst}.log.
run_pair() {
  local name=$1 module=$2
  shift 2
  local src_args=() dst_args=()
  while (( $# > 0 )) && [[ $1 != -- ]]; do src_args+=("$1"); shift; done
  [[ ${1:-} == -- ]] && shift
  dst_args=("$@")
  "$BIN" "$module" source --to "127.0.0.1:$CTRL_PORT" --channel "$name" --no-udp \
    "${src_args[@]}" >"$WORK/$name.src.log" 2>&1 &
  local src_pid=$!
  PIDS+=("$src_pid")
  "$BIN" "$module" destination --to "127.0.0.1:$CTRL_PORT" --channel "$name" --no-udp --yes \
    "${dst_args[@]}" >"$WORK/$name.dst.log" 2>&1 &
  local dst_pid=$!
  PIDS+=("$dst_pid")
  SRC_RC=0
  DST_RC=0
  wait "$src_pid" || SRC_RC=$?
  wait "$dst_pid" || DST_RC=$?
}

# log_has <file> <text>: whether the de-coloured log holds <text>. Not
# `| grep -q`: under pipefail the early exit makes the writer's SIGPIPE fail
# a match that was found.
log_has() {
  rb_strip_ansi <"$1" | grep -F -- "$2" >/dev/null
}

show_logs() { # case
  rb_strip_ansi <"$WORK/$1.src.log" | grep -vE 'items [0-9]+/' | tail -15 || true
  rb_strip_ansi <"$WORK/$1.dst.log" | grep -vE 'items [0-9]+/' | tail -15 || true
}

# check_hot_verified <case> <label>: both peers' hot-backup records carry one
# commitment, and the destination counted skipped items.
check_hot_verified() {
  local name=$1 label=$2 src_digest dst_digest
  src_digest=$(rb_strip_ansi <"$WORK/$name.src.log" | grep 'BACKUP VERIFIED (hot backup)' |
    tail -n1 | grep -oE 'blake3=[0-9a-f]{64}' | cut -d= -f2 || true)
  dst_digest=$(rb_strip_ansi <"$WORK/$name.dst.log" | grep 'RESTORE VERIFIED (hot backup)' |
    tail -n1 | grep -oE 'blake3=[0-9a-f]{64}' | cut -d= -f2 || true)
  if [[ -n $src_digest && $src_digest == "$dst_digest" ]]; then
    pass "$label both peers report the hot-backup read-back with one commitment"
  else
    fail "$label verification: source='${src_digest}' destination='${dst_digest}'"
    show_logs "$name"
  fi
  if log_has "$WORK/$name.src.log" 'BACKUP VERIFIED: source unchanged'; then
    fail "$label the hot source claims an unchanged source"
  fi
}

# skipped_count <case>: the "items skipped: N" the destination printed, 0 if none.
skipped_count() {
  rb_strip_ansi <"$WORK/$1.dst.log" | grep -oE 'items skipped: [0-9]+' |
    awk '{ n = $3 } END { print n + 0 }'
}

# --- filesystem ---------------------------------------------------------------
FS_FILES=2000
python3 - "$WORK/fs-seed" "$FS_FILES" <<'PY'
import os, sys
root, files = sys.argv[1], int(sys.argv[2])
for n in range(files):
    d = os.path.join(root, f"d{n % 20:02d}")
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, f"f{n:05d}"), "wb") as out:
        out.write((f"file {n:05d} " * 1200).encode())
PY

# Appends to, removes and adds files of the tree at random until killed.
start_fs_writer() { # root
  python3 - "$1" "$FS_FILES" <<'PY' &
import os, random, sys, time
root, files = sys.argv[1], int(sys.argv[2])
rng = random.Random(7)
step = 0
while True:
    n = rng.randrange(files)
    path = os.path.join(root, f"d{n % 20:02d}", f"f{n:05d}")
    action = rng.random()
    try:
        if action < 0.6:
            with open(path, "ab") as out:
                out.write(b"x" * rng.randrange(1, 500))
        elif action < 0.8:
            os.remove(path)
        else:
            with open(os.path.join(root, f"d{n % 20:02d}", f"new{step:06d}"), "wb") as out:
                out.write(f"new {step}".encode())
    except FileNotFoundError:
        pass
    step += 1
    time.sleep(0.003)
PY
  WRITER_PID=$!
  PIDS+=("$WRITER_PID")
}

stop_writer() {
  kill "$WRITER_PID" >/dev/null 2>&1 || true
  wait "$WRITER_PID" 2>/dev/null || true
}

FS_ARGS=(--max-rate 6000000)
export RUST_BACKUP_TEST_SEGMENT_ITEMS=400

cp -a "$WORK/fs-seed" "$WORK/fs-src"
start_fs_writer "$WORK/fs-src"
run_pair hotfs01 filesystem --root "$WORK/fs-src" --hot-backup "${FS_ARGS[@]}" -- \
  --root "$WORK/fs-dst" --hot-backup
stop_writer
if (( SRC_RC == 0 && DST_RC == 0 )); then
  pass "HOT-FS-01 transfer: both peers exited 0 while the tree was written"
else
  fail "HOT-FS-01 transfer: source=$SRC_RC destination=$DST_RC"
  show_logs hotfs01
fi
check_hot_verified hotfs01 "HOT-FS-01"
if log_has "$WORK/hotfs01.src.log" 'the run is cut into'; then
  pass "HOT-FS-01 the hot run was cut into segments"
else
  fail "HOT-FS-01 the hot run was not segmented; the case proves less than it says"
fi
fs_skipped=$(skipped_count hotfs01)
if (( fs_skipped > 0 )) &&
    log_has "$WORK/hotfs01.src.log" 'hot backup: skipped, not in the copy: file'; then
  pass "HOT-FS-01 ${fs_skipped} file(s) changed while read were skipped and named"
else
  fail "HOT-FS-01 no file was skipped (${fs_skipped}); the writer missed the transfer"
fi
# Every restored file is a state the source held: the seed itself, the seed
# plus appended bytes, or (removed, then appended to) appended bytes alone; a
# new file holds what it was created with.
if python3 - "$WORK/fs-seed" "$WORK/fs-dst" <<'PY'
import os, sys
seed, dst = sys.argv[1], sys.argv[2]
bad, untouched_missing = [], 0
for dirpath, _, names in os.walk(dst):
    for name in names:
        path = os.path.join(dirpath, name)
        rel = os.path.relpath(path, dst)
        data = open(path, "rb").read()
        if name.startswith("new"):
            if data != f"new {int(name[3:])}".encode():
                bad.append(rel)
            continue
        # Appended to, or removed and then re-created by an append.
        original = open(os.path.join(seed, rel), "rb").read()
        rest = data[len(original):] if data.startswith(original) else data
        if rest.strip(b"x"):
            bad.append(rel)
if bad:
    print("not a state the source held:", bad[:10])
    sys.exit(1)
PY
then
  pass "HOT-FS-01 every restored file is a state the source really held"
else
  fail "HOT-FS-01 a restored file is not a state the source held"
fi

cp -a "$WORK/fs-seed" "$WORK/fs-src2"
run_pair hotfs02 filesystem --root "$WORK/fs-src2" --hot-backup -- --root "$WORK/fs-dst2"
if (( DST_RC == 3 )) && (( SRC_RC != 0 )) &&
    log_has "$WORK/hotfs02.dst.log" 'pass --hot-backup to the destination' &&
    [[ ! -e $WORK/fs-dst2/d00 ]]; then
  pass "HOT-FS-02 a destination without --hot-backup refuses the plan (exit 3) and writes nothing"
else
  fail "HOT-FS-02 no consent: source=$SRC_RC destination=$DST_RC"
  show_logs hotfs02
fi

start_fs_writer "$WORK/fs-src2"
run_pair hotfs03 filesystem --root "$WORK/fs-src2" "${FS_ARGS[@]}" -- --root "$WORK/fs-dst3"
stop_writer
if (( SRC_RC == 6 )); then
  pass "HOT-FS-03 a cold backup of the written tree fails as a source mutation (exit 6)"
else
  fail "HOT-FS-03 cold backup under writes: source=$SRC_RC destination=$DST_RC (want source 6)"
  show_logs hotfs03
fi

# --- S3 -----------------------------------------------------------------------
S3_OBJECTS=1500
S3_PORT=$(rb_free_port)
docker run -d --name "$MINIO" -p "127.0.0.1:${S3_PORT}:9000" -e MINIO_ROOT_USER=minioadmin \
  -e MINIO_ROOT_PASSWORD=minioadmin "$RB_MINIO_IMAGE" server /data >/dev/null
for _ in $(seq 1 60); do
  curl -fsS "http://127.0.0.1:${S3_PORT}/minio/health/live" >/dev/null 2>&1 && break
  sleep 1
done
mc_run() { # shell snippet, run with the alias `m` set
  docker run --rm --network host --user "$(id -u):$(id -g)" -e HOME=/tmp \
    -v "$WORK:/work" --entrypoint /bin/sh "$RB_MINIO_IMAGE" -c \
    "mc alias set m http://127.0.0.1:${S3_PORT} minioadmin minioadmin >/dev/null && $1"
}
python3 - "$WORK/s3-seed/in" "$S3_OBJECTS" <<'PY'
import os, sys
root, objects = sys.argv[1], int(sys.argv[2])
for n in range(objects):
    d = os.path.join(root, f"p{n % 15:02d}")
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, f"o{n:05d}"), "wb") as out:
        out.write((f"object {n:05d} " * 1100).encode())
PY
mc_run 'for b in hot cold hotlo coldlo; do mc mb m/$b >/dev/null && mc cp --recursive /work/s3-seed/in/ m/$b/in/ >/dev/null; done'

# Rewrites (to another size), removes and adds objects at random until killed.
start_s3_writer() { # bucket
  docker run --rm --network host --name "rb-hot-mc-$$" --user "$(id -u):$(id -g)" -e HOME=/tmp \
    --entrypoint /bin/sh "$RB_MINIO_IMAGE" -c "
    mc alias set m http://127.0.0.1:${S3_PORT} minioadmin minioadmin >/dev/null
    i=0
    while :; do
      n=\$(( (i * 7919) % ${S3_OBJECTS} ))
      key=\$(printf 'in/p%02d/o%05d' \$((n % 15)) \$n)
      case \$((i % 5)) in
        0|1|2) printf 'v2 %s' \"\$key\" | mc pipe m/$1/\$key >/dev/null 2>&1 ;;
        3) mc rm m/$1/\$key >/dev/null 2>&1 ;;
        4) printf 'new %s' \$i | mc pipe m/$1/in/new/n\$i >/dev/null 2>&1 ;;
      esac
      i=\$((i + 1))
    done" >/dev/null 2>&1 &
  WRITER_PID=$!
  PIDS+=("$WRITER_PID")
}

stop_s3_writer() {
  docker rm -f "rb-hot-mc-$$" >/dev/null 2>&1 || true
  stop_writer
}

# Every object restored into `bucket` is a version the source really held: the
# seed, its rewrite, or a new object.
check_s3_versions() { # bucket label
  rm -rf "$WORK/s3-copy"
  mc_run "mc cp --recursive m/$1/in/ /work/s3-copy/ >/dev/null"
  if python3 - "$WORK/s3-seed/in" "$WORK/s3-copy" <<'PY'
import os, sys
seed, copy = sys.argv[1], sys.argv[2]
bad = []
for dirpath, _, names in os.walk(copy):
    for name in names:
        path = os.path.join(dirpath, name)
        rel = os.path.relpath(path, copy)
        data = open(path, "rb").read()
        if rel.startswith("new/"):
            ok = data == f"new {name[1:]}".encode()
        else:
            ok = data in (open(os.path.join(seed, rel), "rb").read(), f"v2 in/{rel}".encode())
        if not ok:
            bad.append(rel)
if bad:
    print("not a state the source held:", bad[:10])
    sys.exit(1)
PY
  then
    pass "$2 every restored object is a version the source really held"
  else
    fail "$2 a restored object is not a version the source held"
  fi
}

S3_COMMON=(--endpoint "http://127.0.0.1:${S3_PORT}" --access-key minioadmin --secret-key minioadmin --path-style)
export RUST_BACKUP_TEST_SEGMENT_ITEMS=300
start_s3_writer hot
run_pair hots301 s3 --bucket hot --prefix in/ "${S3_COMMON[@]}" --hot-backup --max-rate 1500000 -- \
  --bucket hotcopy --prefix in/ "${S3_COMMON[@]}" --hot-backup -P create_bucket=true
stop_s3_writer
if (( SRC_RC == 0 && DST_RC == 0 )); then
  pass "HOT-S3-01 transfer: both peers exited 0 while the bucket was written"
else
  fail "HOT-S3-01 transfer: source=$SRC_RC destination=$DST_RC"
  show_logs hots301
fi
check_hot_verified hots301 "HOT-S3-01"
s3_skipped=$(skipped_count hots301)
if (( s3_skipped > 0 )); then
  pass "HOT-S3-01 ${s3_skipped} object(s) replaced or removed while read were skipped"
else
  fail "HOT-S3-01 no object was skipped; the writer missed the transfer"
fi
check_s3_versions hotcopy "HOT-S3-01"

start_s3_writer cold
run_pair hots302 s3 --bucket cold --prefix in/ "${S3_COMMON[@]}" --max-rate 1500000 -- \
  --bucket coldcopy --prefix in/ "${S3_COMMON[@]}" -P create_bucket=true
stop_s3_writer
if (( SRC_RC == 6 )); then
  pass "HOT-S3-02 a cold backup of the written bucket fails as a source mutation (exit 6)"
else
  fail "HOT-S3-02 cold backup under writes: source=$SRC_RC destination=$DST_RC (want source 6)"
  show_logs hots302
fi

start_s3_writer hotlo
run_pair hots303 s3 --bucket hotlo --prefix in/ "${S3_COMMON[@]}" --hot-backup --listing-only \
  --max-rate 1500000 -- --bucket hotlocopy --prefix in/ "${S3_COMMON[@]}" --hot-backup \
  -P create_bucket=true
stop_s3_writer
if (( SRC_RC == 0 && DST_RC == 0 )); then
  pass "HOT-S3-03 listing-only transfer: both peers exited 0 while the bucket was written"
else
  fail "HOT-S3-03 listing-only transfer: source=$SRC_RC destination=$DST_RC"
  show_logs hots303
fi
if log_has "$WORK/hots303.src.log" 'listing-only plan'; then
  pass "HOT-S3-03 the plan was built from the listing alone"
else
  fail "HOT-S3-03 the source did not build a listing-only plan"
fi
check_hot_verified hots303 "HOT-S3-03"
s3_skipped=$(skipped_count hots303)
if (( s3_skipped > 0 )); then
  pass "HOT-S3-03 ${s3_skipped} object(s) replaced or removed while read were skipped"
else
  fail "HOT-S3-03 no object was skipped; the writer missed the transfer"
fi
check_s3_versions hotlocopy "HOT-S3-03"

start_s3_writer coldlo
run_pair hots304 s3 --bucket coldlo --prefix in/ "${S3_COMMON[@]}" --listing-only \
  --max-rate 1500000 -- --bucket coldlocopy --prefix in/ "${S3_COMMON[@]}" -P create_bucket=true
stop_s3_writer
if (( SRC_RC == 6 )); then
  pass "HOT-S3-04 a listing-only cold backup of the written bucket fails as a source mutation (exit 6)"
else
  fail "HOT-S3-04 listing-only cold backup under writes: source=$SRC_RC destination=$DST_RC (want source 6)"
  show_logs hots304
fi
unset RUST_BACKUP_TEST_SEGMENT_ITEMS

# --- MongoDB ------------------------------------------------------------------
MG_SRC_PORT=$(rb_free_port)
MG_DST_PORT=$(rb_free_port)
docker run -d --name "$MONGO_SRC" -p "127.0.0.1:${MG_SRC_PORT}:27017" "$MONGO_IMAGE" >/dev/null
docker run -d --name "$MONGO_DST" -p "127.0.0.1:${MG_DST_PORT}:27017" "$MONGO_IMAGE" >/dev/null
mongo_ready() { docker exec "$1" mongosh --quiet --eval 'db.adminCommand({ ping: 1 }).ok' 2>/dev/null | grep 1 >/dev/null; }
for _ in $(seq 1 90); do
  mongo_ready "$MONGO_SRC" && mongo_ready "$MONGO_DST" && break
  sleep 1
done
docker exec "$MONGO_SRC" mongosh --quiet hotdb --eval '
  for (let c of ["a", "b"]) {
    const docs = [];
    for (let i = 0; i < 40000; i++) docs.push({ _id: i, v: "x".repeat(300), n: i });
    db[c].insertMany(docs);
  }' >/dev/null

# Inserts, updates and deletes until a document lands in the `stop` database
# (a database the backup does not copy).
start_mongo_writer() {
  docker exec "$MONGO_SRC" mongosh --quiet --eval 'db.getSiblingDB("stop").flag.deleteMany({})' >/dev/null
  docker exec "$MONGO_SRC" mongosh --quiet hotdb --eval '
    const stop = db.getSiblingDB("stop").flag;
    // Past every id an earlier writer inserted.
    let i = 100000 + db.a.countDocuments({ v: "w" }) + 1000000 * Math.floor(Math.random() * 1000);
    while (!stop.findOne()) {
      db.a.insertOne({ _id: i, v: "w", n: i });
      db.b.updateOne({ _id: i % 40000 }, { $set: { v: "updated " + i } });
      db.a.deleteOne({ _id: (i * 13) % 40000 });
      i++;
    }' >/dev/null 2>&1 &
  WRITER_PID=$!
  PIDS+=("$WRITER_PID")
}

stop_mongo_writer() {
  docker exec "$MONGO_SRC" mongosh --quiet --eval 'db.getSiblingDB("stop").flag.insertOne({ stop: 1 })' >/dev/null
  stop_writer
}

MG_SRC=(--host 127.0.0.1 --port "$MG_SRC_PORT" --database hotdb --max-rate 2000000)
MG_DST=(--host 127.0.0.1 --port "$MG_DST_PORT")
before=$(docker exec "$MONGO_SRC" mongosh --quiet hotdb --eval 'db.a.countDocuments({ v: "w" })')
start_mongo_writer
run_pair hotmg01 mongodb "${MG_SRC[@]}" --hot-backup -- "${MG_DST[@]}" --hot-backup
stop_mongo_writer
after=$(docker exec "$MONGO_SRC" mongosh --quiet hotdb --eval 'db.a.countDocuments({ v: "w" })')
if (( SRC_RC == 0 && DST_RC == 0 )); then
  pass "HOT-MG-01 transfer: both peers exited 0 while the database was written"
else
  fail "HOT-MG-01 transfer: source=$SRC_RC destination=$DST_RC"
  show_logs hotmg01
fi
check_hot_verified hotmg01 "HOT-MG-01"
if [[ $before != "$after" ]]; then
  pass "HOT-MG-01 writer: the writer inserted $((after - before)) documents during the run"
else
  fail "HOT-MG-01 writer: the source did not change; the case proves nothing"
fi

start_mongo_writer
run_pair hotmg02 mongodb "${MG_SRC[@]}" -- "${MG_DST[@]}" --overwrite \
  --confirm-overwrite "127.0.0.1:${MG_DST_PORT}"
stop_mongo_writer
if (( SRC_RC == 6 )); then
  pass "HOT-MG-02 a cold backup of the written database fails as a source mutation (exit 6)"
else
  fail "HOT-MG-02 cold backup under writes: source=$SRC_RC destination=$DST_RC (want source 6)"
  show_logs hotmg02
fi

echo "T-HOT summary: ${PASS} pass, ${FAIL} fail"
(( FAIL == 0 ))
