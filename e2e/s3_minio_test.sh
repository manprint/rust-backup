#!/usr/bin/env bash
# T-S3-MINIO + T-S3-IMMUT + T-IMMUT-S3-LP: real streaming S3 source ->
# destination, including a full run driven by a least-privilege identity whose
# read-onlyness is proven from MinIO's own API trace.
# Requires docker and cargo. The script leaves no containers or host files behind.
set -euo pipefail

source "$(dirname "$0")/lib.sh"
rb_build_release
root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
src_name=rb-s3-src-$$
dst_name=rb-s3-dst-$$
containers=()
server_pid=
source_pid=
dst_pid=
cleanup() {
  status=$?
  if [[ $status -ne 0 ]]; then
    for log in server source destination overwrite-source overwrite-destination abort-source abort-destination lp-source lp-destination seg-source seg-destination lo-source lo-destination loseg-source loseg-destination lotag-source lotag-destination oldpeer-source oldpeer-destination; do
      printf -- '--- %s log ---\n' "$log" >&2
      sed -n '1,240p' "$work/$log.log" >&2 2>/dev/null || true
    done
  fi
  [[ -n "${dst_pid:-}" ]] && kill "$dst_pid" 2>/dev/null || true
  [[ -n "${source_pid:-}" ]] && kill "$source_pid" 2>/dev/null || true
  [[ -n "${server_pid:-}" ]] && kill "$server_pid" 2>/dev/null || true
  for container in "${containers[@]:-}"; do
    docker rm -f "$container" >/dev/null 2>&1 || true
  done
  for container in "${containers[@]:-}"; do
    if docker container inspect "$container" >/dev/null 2>&1; then
      printf 'FAIL: leaked container %s\n' "$container" >&2
      status=1
    fi
  done
  if [[ ${RUST_BACKUP_E2E_KEEP:-0} == 1 ]]; then
    printf 'kept e2e workdir: %s\n' "$work" >&2
  else
    rm -rf "$work"
  fi
  return "$status"
}
trap cleanup EXIT

mkdir -p "$work/seed/nested"
printf 'rust-backup S3 smoke\n' > "$work/seed/nested/hello.txt"
# More than two 5 MiB parts: required to exercise a failure between uploads.
dd if=/dev/urandom of="$work/seed/large.bin" bs=1M count=12 status=none
touch "$work/seed/empty"
mkdir -p "$work/seed/sse"
printf 'stored with SSE-S3\n' > "$work/seed/sse/secret.txt"
# A per-run static key gives both servers SSE-S3 (`AES256`), so the copy of an
# encrypted object can be checked for staying encrypted.
kms_key="rb-e2e-key:$(head -c 32 /dev/urandom | base64)"

start_minio() { # name host-port
  # The image is pinned in lib.sh (RB_MINIO_IMAGE): MinIO's own registries no
  # longer serve it anonymously.
  docker run -d --name "$1" -p "$2:9000" -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin -e MINIO_KMS_SECRET_KEY="$kms_key" "$RB_MINIO_IMAGE" server /data >/dev/null
  containers+=("$1")
}
start_minio "$src_name" 19000
start_minio "$dst_name" 19001
minio_ready=0
for _ in {1..30}; do
  if curl -fsS http://127.0.0.1:19000/minio/health/live >/dev/null 2>&1 \
    && curl -fsS http://127.0.0.1:19001/minio/health/live >/dev/null 2>&1; then
    minio_ready=1
    break
  fi
  sleep 1
done
(( minio_ready == 1 )) || { echo 'MinIO health checks did not become ready' >&2; exit 1; }
MC_IMAGE=$RB_MINIO_IMAGE
mc() {
  docker run --rm --network host -v "$work/seed:/seed:ro" --entrypoint /bin/sh "$MC_IMAGE" -c \
    'mc alias set src http://127.0.0.1:19000 minioadmin minioadmin >/dev/null && mc alias set dst http://127.0.0.1:19001 minioadmin minioadmin >/dev/null && mc "$@"' sh "$@"
}
# Run a shell snippet inside the mc image with the source alias already set. The
# snippet is expanded by *this* shell but reaches the container as text, so a
# `"$RB_RO_SECRET"` inside it is resolved by the container's shell from the
# environment (`-e RB_RO_SECRET`) and never appears in any argument vector.
mc_sh() { # shell-snippet
  docker run --rm --network host -e RB_RO_SECRET -v "$work/seed:/seed:ro" \
    --entrypoint /bin/sh "$MC_IMAGE" -c \
    "mc alias set src http://127.0.0.1:19000 minioadmin minioadmin >/dev/null && $1"
}
mc mb src/source >/dev/null
mc cp --recursive /seed/ src/source/in/ >/dev/null
mc cp --attr 'Content-Type=text/x-rust-backup-e2e;origin=rust-backup-e2e' \
  /seed/nested/hello.txt src/source/in/nested/hello.txt >/dev/null
mc cp --enc-s3 src/source/in/sse/ /seed/sse/secret.txt src/source/in/sse/secret.txt >/dev/null
mc stat --json src/source/in/sse/secret.txt | grep -Eq '"X-Amz-Server-Side-Encryption": ?"AES256"'
mc anonymous set download src/source >/dev/null
before=$(mc ls --recursive --json src/source | sort)
printf 'MinIO seeded\n' >&2

cd "$root"
"$RB_E2E_BIN" server --bind-addr 127.0.0.1 --control-port 7840 >"$work/server.log" 2>&1 &
server_pid=$!
sleep 1
"$RB_E2E_BIN" s3 source --to 127.0.0.1:7840 --channel minio-e2e --no-udp --carriers 4 --bucket source --prefix in/ --endpoint http://127.0.0.1:19000 --access-key minioadmin --secret-key minioadmin --path-style >"$work/source.log" 2>&1 &
source_pid=$!
sleep 1
"$RB_E2E_BIN" s3 destination --to 127.0.0.1:7840 --channel minio-e2e --no-udp --yes --bucket destination --prefix out/ --endpoint http://127.0.0.1:19001 --access-key minioadmin --secret-key minioadmin --path-style -P create_bucket=true >"$work/destination.log" 2>&1 &
dst_pid=$!
printf 'Relay, source and destination started\n' >&2
wait "$source_pid"
printf 'Source finished\n' >&2
wait "$dst_pid"
printf 'Destination finished\n' >&2
rb_assert_formal_verification "$work/source.log" "$work/destination.log"
# The source above deliberately asks for four carriers. S3 restores from one, and
# the destination is what enforces that, so the negotiated count must come back as
# 1: any other value means the per-module cap stopped being applied — and a
# mismatch that deadlocked instead of downgrading would never reach this line.
rb_assert_carriers 1 "$work/source.log" "$work/destination.log"
after=$(mc ls --recursive --json src/source | sort)
[[ "$before" == "$after" ]]
mc diff --quiet src/source/in/ dst/destination/out/
mc anonymous get dst/destination | grep -q 'download'
mc stat --json dst/destination/out/nested/hello.txt | grep -q 'rust-backup-e2e'
# SSE-S3 survives the copy; the read-back would have refused a decrypted one.
mc stat --json dst/destination/out/sse/secret.txt | grep -Eq '"X-Amz-Server-Side-Encryption": ?"AES256"'

# A retry with --overwrite must replace existing keys and remove stale keys
# inside the declared destination prefix before it can be formally verified.
printf 'stale destination object\n' >"$work/seed/stale.txt"
mc cp /seed/stale.txt dst/destination/out/stale.txt >/dev/null
source_pid='' dst_pid=''
"$RB_E2E_BIN" s3 source --to 127.0.0.1:7840 --channel minio-overwrite --no-udp --bucket source --prefix in/ --endpoint http://127.0.0.1:19000 --access-key minioadmin --secret-key minioadmin --path-style >"$work/overwrite-source.log" 2>&1 &
source_pid=$!
sleep 1
"$RB_E2E_BIN" s3 destination --to 127.0.0.1:7840 --channel minio-overwrite --no-udp --yes --overwrite --confirm-overwrite destination --bucket destination --prefix out/ --endpoint http://127.0.0.1:19001 --access-key minioadmin --secret-key minioadmin --path-style >"$work/overwrite-destination.log" 2>&1 &
dst_pid=$!
wait "$source_pid"
wait "$dst_pid"
rb_assert_formal_verification "$work/overwrite-source.log" "$work/overwrite-destination.log"
if mc stat dst/destination/out/stale.txt >/dev/null 2>&1; then
  echo 'stale S3 object survived --overwrite' >&2
  exit 1
fi
mc diff --quiet src/source/in/ dst/destination/out/

# Inject after the first completed multipart part. The destination returns a
# phase-tagged Apply error only after `abort_upload` has removed the upload.
source_pid='' dst_pid=''
RUST_BACKUP_S3_TEST_FAIL_AFTER_PART=1 "$RB_E2E_BIN" s3 source --to 127.0.0.1:7840 --channel minio-abort --no-udp --bucket source --prefix in/ --endpoint http://127.0.0.1:19000 --access-key minioadmin --secret-key minioadmin --path-style >"$work/abort-source.log" 2>&1 &
source_pid=$!
sleep 1
RUST_BACKUP_S3_TEST_FAIL_AFTER_PART=1 "$RB_E2E_BIN" s3 destination --to 127.0.0.1:7840 --channel minio-abort --no-udp --yes --bucket destination --prefix abort/ --endpoint http://127.0.0.1:19001 --access-key minioadmin --secret-key minioadmin --path-style >"$work/abort-destination.log" 2>&1 &
dst_pid=$!
set +e
wait "$source_pid"; abort_source_rc=$?
wait "$dst_pid"; abort_destination_rc=$?
set -e
[[ $abort_source_rc -ne 0 && $abort_destination_rc -ne 0 ]]
after_abort=$(mc ls --recursive --json src/source | sort)
[[ "$before" == "$after_abort" ]]
if mc ls --incomplete --recursive --json dst/destination 2>/dev/null | grep -q .; then
  echo 'orphan multipart upload after injected abort' >&2
  exit 1
fi
# T-IMMUT-S3-LP: the same backup, run by an identity that holds only the
# documented read policy, with MinIO's own trace as the evidence. The harness
# first drops the bucket's anonymous download grant, so the reads that follow
# can only be authorized by the user policy under test.
mc anonymous set none src/source >/dev/null
export RB_RO_SECRET=rb-e2e-readonly-secret
rb_minio_readonly_policy source >"$work/seed/rb-ro-policy.json"
mc_sh 'mc admin user add src rb-ro "$RB_RO_SECRET"' >/dev/null
mc_sh 'mc admin policy create src rb-readonly /seed/rb-ro-policy.json' >/dev/null
mc_sh 'mc admin policy attach src rb-readonly --user rb-ro' >/dev/null

trace_name=rb-s3-trace-$$
containers+=("$trace_name")
docker run -d --name "$trace_name" --network host --entrypoint /bin/sh "$MC_IMAGE" -c \
  'mc alias set src http://127.0.0.1:19000 minioadmin minioadmin >/dev/null && mc admin trace --json src' >/dev/null
sleep 2

source_pid='' dst_pid=''
# The source's credentials go through the environment of this one child process:
# a flag would publish the secret key in the host process list.
(
  export RUST_BACKUP_ACCESS_KEY=rb-ro RUST_BACKUP_SECRET_KEY="$RB_RO_SECRET"
  exec "$RB_E2E_BIN" s3 source --to 127.0.0.1:7840 --channel minio-lp --no-udp --bucket source --prefix in/ --endpoint http://127.0.0.1:19000 --path-style >"$work/lp-source.log" 2>&1
) &
source_pid=$!
sleep 1
"$RB_E2E_BIN" s3 destination --to 127.0.0.1:7840 --channel minio-lp --no-udp --yes --overwrite --confirm-overwrite destination --bucket destination --prefix lp/ --endpoint http://127.0.0.1:19001 --access-key minioadmin --secret-key minioadmin --path-style >"$work/lp-destination.log" 2>&1 &
dst_pid=$!
wait "$source_pid"
wait "$dst_pid"
rb_assert_formal_verification "$work/lp-source.log" "$work/lp-destination.log"
docker stop "$trace_name" >/dev/null
docker logs "$trace_name" >"$work/trace.json" 2>/dev/null || true
rb_minio_assert_readonly_trace "$work/trace.json"
mc diff --quiet src/source/in/ dst/destination/lp/

# And the server refuses a write with those credentials — the guarantee does not
# depend on this tool being well-behaved.
if mc_sh 'mc alias set ro http://127.0.0.1:19000 rb-ro "$RB_RO_SECRET" >/dev/null && mc cp /seed/stale.txt ro/source/in/denied.txt' >/dev/null 2>&1; then
  echo 'the least-privilege identity was allowed to write to the source bucket' >&2
  exit 1
fi
after_lp=$(mc ls --recursive --json src/source | sort)
[[ "$before" == "$after_lp" ]]
printf 'PASS T-IMMUT-S3-LP\n'

# T-S3-SEG: a source larger than one plan runs as one segmented run. The test
# shrinks the segment to two objects, so the seed is cut into several key
# ranges; stale destination objects before, between and after the ranges must
# all go with --overwrite, and the run is still read by the read-only identity.
for stale in seg/0-first.txt seg/nested/zz-between.txt seg/zzz-last.txt; do
  mc cp /seed/stale.txt "dst/destination/$stale" >/dev/null
done
source_pid='' dst_pid=''
(
  export RUST_BACKUP_ACCESS_KEY=rb-ro RUST_BACKUP_SECRET_KEY="$RB_RO_SECRET"
  export RUST_BACKUP_TEST_SEGMENT_ITEMS=2
  exec "$RB_E2E_BIN" s3 source --to 127.0.0.1:7840 --channel minio-seg --no-udp --bucket source --prefix in/ --endpoint http://127.0.0.1:19000 --path-style >"$work/seg-source.log" 2>&1
) &
source_pid=$!
sleep 1
"$RB_E2E_BIN" s3 destination --to 127.0.0.1:7840 --channel minio-seg --no-udp --yes --overwrite --confirm-overwrite destination --bucket destination --prefix seg/ --endpoint http://127.0.0.1:19001 --access-key minioadmin --secret-key minioadmin --path-style >"$work/seg-destination.log" 2>&1 &
dst_pid=$!
wait "$source_pid"
wait "$dst_pid"
rb_assert_formal_verification "$work/seg-source.log" "$work/seg-destination.log"
# Progressive (1.7.0): the segments are cut while the bucket is listed, and
# the first one is under way before the listing ends.
grep -q 'the run is cut into segments of at most 2 items while the source is still being listed' "$work/seg-source.log"
grep -q 'S3 segment 1/? cut from the listing' "$work/seg-source.log"
grep -q 'segments, each verified' "$work/seg-destination.log"
mc diff --quiet src/source/in/ dst/destination/seg/
after_seg=$(mc ls --recursive --json src/source | sort)
[[ "$before" == "$after_seg" ]]
printf 'PASS T-S3-SEG\n'

# T-S3-LISTING: --listing-only. The plan is the listing alone and each object's
# headers travel in its own stream, ahead of its bytes. The same copy as the
# first run (user metadata, SSE-S3, a 12 MiB multipart object, an empty one),
# formally verified, by the read-only identity, source unchanged — and MinIO's
# trace shows not one HeadObject, while every object's tags and ACL were still
# read.
trace_lo=rb-s3-trace-lo-$$
containers+=("$trace_lo")
docker run -d --name "$trace_lo" --network host --entrypoint /bin/sh "$MC_IMAGE" -c \
  'mc alias set src http://127.0.0.1:19000 minioadmin minioadmin >/dev/null && mc admin trace --json src' >/dev/null
sleep 2
source_pid='' dst_pid=''
(
  export RUST_BACKUP_ACCESS_KEY=rb-ro RUST_BACKUP_SECRET_KEY="$RB_RO_SECRET"
  exec "$RB_E2E_BIN" s3 source --to 127.0.0.1:7840 --channel minio-lo --no-udp --bucket source --prefix in/ --endpoint http://127.0.0.1:19000 --path-style --listing-only >"$work/lo-source.log" 2>&1
) &
source_pid=$!
sleep 1
"$RB_E2E_BIN" s3 destination --to 127.0.0.1:7840 --channel minio-lo --no-udp --yes --bucket destination --prefix lo/ --endpoint http://127.0.0.1:19001 --access-key minioadmin --secret-key minioadmin --path-style >"$work/lo-destination.log" 2>&1 &
dst_pid=$!
wait "$source_pid"
wait "$dst_pid"
rb_assert_formal_verification "$work/lo-source.log" "$work/lo-destination.log"
grep -q 'listing-only plan' "$work/lo-source.log"
docker stop "$trace_lo" >/dev/null
docker logs "$trace_lo" >"$work/lo-trace.json" 2>/dev/null || true
rb_minio_assert_readonly_trace "$work/lo-trace.json"
objects_in=$(mc ls --recursive src/source/in/ | wc -l)
python3 - "$work/lo-trace.json" "$objects_in" <<'PY'
import collections, json, sys
calls = collections.Counter()
for line in open(sys.argv[1], encoding="utf-8", errors="replace"):
    try:
        record = json.loads(line)
    except ValueError:
        continue
    calls[record.get("api") or (record.get("trace") or {}).get("funcName")] += 1
objects = int(sys.argv[2])
problems = []
if calls["s3.HeadObject"]:
    problems.append("%d HeadObject" % calls["s3.HeadObject"])
for api in ("s3.GetObjectTagging", "s3.GetObjectACL"):
    if calls[api] < objects:
        problems.append("%s %d < %d objects" % (api, calls[api], objects))
if problems:
    print("listing-only trace: " + "; ".join(problems), dict(calls), file=sys.stderr)
    sys.exit(1)
PY
mc diff --quiet src/source/in/ dst/destination/lo/
mc stat --json dst/destination/lo/nested/hello.txt | grep -q 'rust-backup-e2e'
mc stat --json dst/destination/lo/nested/hello.txt | grep -q 'text/x-rust-backup-e2e'
mc stat --json dst/destination/lo/sse/secret.txt | grep -Eq '"X-Amz-Server-Side-Encryption": ?"AES256"'
after_lo=$(mc ls --recursive --json src/source | sort)
[[ "$before" == "$after_lo" ]]
printf 'PASS T-S3-LISTING\n'

# T-S3-LISTING-SEG: the same, cut into two-object segments: every segment's
# plan and audit come from the listing.
source_pid='' dst_pid=''
(
  export RUST_BACKUP_ACCESS_KEY=rb-ro RUST_BACKUP_SECRET_KEY="$RB_RO_SECRET"
  export RUST_BACKUP_TEST_SEGMENT_ITEMS=2
  exec "$RB_E2E_BIN" s3 source --to 127.0.0.1:7840 --channel minio-loseg --no-udp --bucket source --prefix in/ --endpoint http://127.0.0.1:19000 --path-style --listing-only >"$work/loseg-source.log" 2>&1
) &
source_pid=$!
sleep 1
"$RB_E2E_BIN" s3 destination --to 127.0.0.1:7840 --channel minio-loseg --no-udp --yes --bucket destination --prefix loseg/ --endpoint http://127.0.0.1:19001 --access-key minioadmin --secret-key minioadmin --path-style >"$work/loseg-destination.log" 2>&1 &
dst_pid=$!
wait "$source_pid"
wait "$dst_pid"
rb_assert_formal_verification "$work/loseg-source.log" "$work/loseg-destination.log"
grep -q 'the run is cut into segments of at most 2 items while the source is still being listed' "$work/loseg-source.log"
# A segment's plan and baseline come from the listing that cut it.
grep -q 'S3 catalog taken from the listing' "$work/loseg-source.log"
mc diff --quiet src/source/in/ dst/destination/loseg/
mc stat --json dst/destination/loseg/nested/hello.txt | grep -q 'rust-backup-e2e'
after_loseg=$(mc ls --recursive --json src/source | sort)
[[ "$before" == "$after_loseg" ]]
printf 'PASS T-S3-LISTING-SEG\n'

# T-S3-LISTING-REFUSE: what the listing cannot show is still refused — during
# the transfer, when the object is read. A tagged object after an ordinary one
# stops the run there; nothing is certified.
mc cp /seed/stale.txt src/source/tagged/a.txt >/dev/null
mc cp --tags 'k=v' /seed/stale.txt src/source/tagged/b.txt >/dev/null
source_pid='' dst_pid=''
"$RB_E2E_BIN" s3 source --to 127.0.0.1:7840 --channel minio-lotag --no-udp --bucket source --prefix tagged/ --endpoint http://127.0.0.1:19000 --access-key minioadmin --secret-key minioadmin --path-style --listing-only >"$work/lotag-source.log" 2>&1 &
source_pid=$!
sleep 1
"$RB_E2E_BIN" s3 destination --to 127.0.0.1:7840 --channel minio-lotag --no-udp --yes --bucket destination --prefix lotag/ --endpoint http://127.0.0.1:19001 --access-key minioadmin --secret-key minioadmin --path-style >"$work/lotag-destination.log" 2>&1 &
dst_pid=$!
set +e
wait "$source_pid"; lotag_source_rc=$?
wait "$dst_pid"; lotag_destination_rc=$?
set -e
[[ $lotag_source_rc -ne 0 && $lotag_destination_rc -ne 0 ]]
grep -q 'has tags; object tags are not preserved' "$work/lotag-source.log"
if grep -q 'RESTORE VERIFIED' "$work/lotag-destination.log"; then
  echo 'a listing-only run with a tagged object was certified' >&2
  exit 1
fi
printf 'PASS T-S3-LISTING-REFUSE\n'

# T-S3-PROGRESSIVE-OLD-PEER: a progressive segmented run (plan format 3) meets
# a 1.6.1 destination, which knows segments but not a progressive run's. It
# refuses the first segment at its preflight, writes nothing, and the source
# names the release both peers need — also when the old destination exits
# before its refusal reaches the source (seen in CI: the source then sees the
# plan stream end with no answer). RB_E2E_OLD_IMAGE overrides the image; an
# image that cannot be pulled skips the test rather than failing it.
old_image=${RB_E2E_OLD_IMAGE:-ghcr.io/manprint/rust-backup:1.6.1}
if docker pull -q "$old_image" >/dev/null 2>&1; then
  source_pid='' dst_pid=''
  (
    export RUST_BACKUP_ACCESS_KEY=rb-ro RUST_BACKUP_SECRET_KEY="$RB_RO_SECRET"
    export RUST_BACKUP_TEST_SEGMENT_ITEMS=2
    exec "$RB_E2E_BIN" s3 source --to 127.0.0.1:7840 --channel minio-oldpeer --no-udp --bucket source --prefix in/ --endpoint http://127.0.0.1:19000 --path-style >"$work/oldpeer-source.log" 2>&1
  ) &
  source_pid=$!
  sleep 1
  old_peer=rb-s3-oldpeer-$$
  containers+=("$old_peer")
  set +e
  docker run --name "$old_peer" --network host "$old_image" s3 destination --to 127.0.0.1:7840 --channel minio-oldpeer --no-udp --yes --bucket destination --prefix oldpeer/ --endpoint http://127.0.0.1:19001 --access-key minioadmin --secret-key minioadmin --path-style >"$work/oldpeer-destination.log" 2>&1
  oldpeer_destination_rc=$?
  wait "$source_pid"; oldpeer_source_rc=$?
  set -e
  source_pid=''
  [[ $oldpeer_source_rc -ne 0 && $oldpeer_destination_rc -ne 0 ]]
  grep -q 'unsupported plan format_version 3' "$work/oldpeer-destination.log"
  grep -q 'needs rust-backup 1.7.0 or later on both peers' "$work/oldpeer-source.log"
  if [[ -n $(mc ls --recursive dst/destination/oldpeer/ 2>/dev/null) ]]; then
    echo 'a 1.6.1 destination wrote part of a progressive run' >&2
    exit 1
  fi
  printf 'PASS T-S3-PROGRESSIVE-OLD-PEER\n'
else
  printf 'SKIP T-S3-PROGRESSIVE-OLD-PEER: %s cannot be pulled\n' "$old_image"
fi

printf 'S3 MinIO e2e passed (metadata/policy/key-set read-back, SSE-S3 preserved, overwrite cleanup, multipart abort cleanup, source immutability, least-privilege run with server-side trace, progressive segmented run, listing-only plan with in-stream headers, old-peer refusal)\n'
