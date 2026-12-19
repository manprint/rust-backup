#!/usr/bin/env bash
# T-S3-STALL: an S3 server that leaves requests unanswered cannot hang a run.
#
# The destination reaches MinIO through a small proxy that applies the faults;
# the source reads MinIO directly and must come out unchanged.
#
#  * T-S3-STALL-TOKEN — what a MinIO of 2022 did when its cached listing lost
#    a block: every ListObjectsV2 that carries a continuation token is left
#    unanswered. The first read-back GetObject is left unanswered too, and
#    every upload body is slowed far past the response timeout. The segmented
#    run must still verify: the listing pages are asked afresh from the last
#    key received, the GET is retried on a new connection, and no upload is
#    cut by the response timeout.
#  * T-S3-STALL-ALL — every ListObjectsV2 is left unanswered: the destination
#    must fail in bounded time, with an error that names the stalled listing,
#    and not wait forever.
#  * T-S3-STALL-LOAD — the 1.9.0 failure: a MinIO that slows down under the
#    listing's own load (each ListObjectsV2 of the source waits a quarter of a
#    second per listing request in flight). Sixteen at once outlive the
#    response timeout; the listing must cut the requests in flight, wait
#    longer, and the run must still verify.
#  * T-S3-STALL-SOURCE — the source's listing is never answered: the source
#    fails its analysis, and the destination must fail with the source's
#    reason (exit 1), not `[Connect] expected Plan frame, got None` (exit 7).
#
# Requires docker, cargo and python3. Leaves no containers or host files behind.
set -euo pipefail

source "$(dirname "$0")/lib.sh"
rb_build_release
root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
minio_name=rb-s3-stall-$$
containers=()
pids=()
cleanup() {
  status=$?
  if [[ $status -ne 0 ]]; then
    for log in server token-proxy token-source token-destination all-proxy all-source \
      all-destination load-proxy load-source load-destination early-proxy early-source \
      early-destination; do
      printf -- '--- %s log ---\n' "$log" >&2
      tail -n 120 "$work/$log.log" >&2 2>/dev/null || true
    done
  fi
  for pid in "${pids[@]:-}"; do
    if [[ -n $pid ]]; then kill "$pid" 2>/dev/null || true; fi
  done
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

minio_port=$(rb_free_port)
control_port=$(rb_free_port)

# The fault proxy. One request per connection (it adds `Connection: close`,
# which SigV4 does not sign), so every request is seen. Modes, comma-separated:
#   token     never answer a ListObjectsV2 that carries a continuation token
#   lists     never answer any ListObjectsV2
#   delimited never answer a ListObjectsV2 with a delimiter (the parallel
#             listing; the reachability probe, which has none, passes)
#   load      hold each ListObjectsV2 for LOAD_STEP per listing request in
#             flight, the request itself included, as a server busy with
#             them would; a request the client gave up on still counts
#             until its time is up
#   get-once  never answer the first GetObject
#   slow-put  pass PUT bodies on at 512 KiB/s
# An unanswered request is held until the client gives up and closes it.
cat >"$work/stall_proxy.py" <<'PY'
import asyncio, sys, time, urllib.parse

listen_port, upstream_port = int(sys.argv[1]), int(sys.argv[2])
modes = set(sys.argv[3].split(","))
log = open(sys.argv[4], "a", buffering=1)
state = {"get": False, "lists": 0}
RATE = 512 * 1024
LOAD_STEP = 0.25

def note(what, method, target):
    log.write(f"{time.strftime('%H:%M:%S')} {what} {method} {target}\n")

async def pump(src, dst, slow=False):
    try:
        while True:
            data = await src.read(16384)
            if not data:
                break
            dst.write(data)
            await dst.drain()
            if slow:
                await asyncio.sleep(len(data) / RATE)
    except (ConnectionError, OSError):
        pass

async def handle(reader, writer):
    try:
        head = await reader.readuntil(b"\r\n\r\n")
    except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, ConnectionError):
        writer.close()
        return
    lines = head.split(b"\r\n")
    method, target, _ = lines[0].decode("latin-1").split(" ", 2)
    split = urllib.parse.urlsplit(target)
    query = urllib.parse.parse_qs(split.query, keep_blank_values=True)
    is_list = method == "GET" and "list-type" in query
    # A GET on a key (bucket and key in the path), not on the bucket: the
    # SDK adds `x-id=GetObject` to the query, so the query is not looked at.
    is_object_get = (method == "GET" and not is_list
                     and len([p for p in split.path.split("/") if p]) >= 2)
    stall = is_list and ("lists" in modes
                         or ("delimited" in modes and "delimiter" in query)
                         or ("token" in modes and "continuation-token" in query))
    if "get-once" in modes and is_object_get and not state["get"]:
        state["get"] = True
        stall = True
    if stall:
        note("STALL", method, target)
        try:
            while await reader.read(65536):
                pass
        except ConnectionError:
            pass
        note("GAVE-UP", method, target)
        writer.close()
        return
    if "load" in modes and is_list:
        state["lists"] += 1
        load = state["lists"]
        try:
            await asyncio.sleep(LOAD_STEP * load)
        finally:
            state["lists"] -= 1
        note(f"LOAD {load}", method, target)
    note("PASS", method, target)
    kept = [line for line in lines[1:]
            if line and not line.lower().startswith(b"connection:")]
    upstream_reader, upstream_writer = await asyncio.open_connection("127.0.0.1", upstream_port)
    upstream_writer.write(b"\r\n".join([lines[0], *kept, b"Connection: close", b"", b""]))
    upload = asyncio.create_task(
        pump(reader, upstream_writer, slow="slow-put" in modes and method == "PUT"))
    await pump(upstream_reader, writer)
    upload.cancel()
    for side in (writer, upstream_writer):
        side.close()

async def main():
    server = await asyncio.start_server(handle, "127.0.0.1", listen_port, limit=1 << 20)
    async with server:
        await server.serve_forever()

asyncio.run(main())
PY

start_proxy() { # name modes -> sets proxy_port, appends to pids
  proxy_port=$(rb_free_port)
  python3 "$work/stall_proxy.py" "$proxy_port" "$minio_port" "$2" "$work/$1.log" &
  pids+=($!)
  rb_wait_tcp 127.0.0.1 "$proxy_port" || { echo "proxy $1 did not start" >&2; exit 1; }
}

docker run -d --name "$minio_name" -p "$minio_port:9000" -e MINIO_ROOT_USER=minioadmin \
  -e MINIO_ROOT_PASSWORD=minioadmin "$RB_MINIO_IMAGE" server /data >/dev/null
containers+=("$minio_name")
minio_ready=0
for _ in {1..30}; do
  if curl -fsS "http://127.0.0.1:$minio_port/minio/health/live" >/dev/null 2>&1; then
    minio_ready=1
    break
  fi
  sleep 1
done
(( minio_ready == 1 )) || { echo 'MinIO did not become ready' >&2; exit 1; }
mc() {
  docker run --rm --network host -v "$work/seed:/seed:ro" --entrypoint /bin/sh "$RB_MINIO_IMAGE" -c \
    "mc alias set m http://127.0.0.1:$minio_port minioadmin minioadmin >/dev/null && mc \"\$@\"" sh "$@"
}

# 2 600 small objects in one "directory" — three listing pages of 1 000, so
# two of them are asked with a continuation token — and a 6 MiB object, which
# is uploaded in two multipart parts.
mkdir -p "$work/seed/big" "$work/seed/nested"
for i in $(seq -w 1 2600); do
  printf 'object %s\n' "$i" >"$work/seed/big/$i.txt"
done
# And 40 small "directories", as an Odoo filestore's `filestore/xx/`, for
# the listing to run in parallel.
for d in $(seq -w 0 39); do
  mkdir -p "$work/seed/d$d"
  printf 'directory %s\n' "$d" >"$work/seed/d$d/file.txt"
done
printf 'nested\n' >"$work/seed/nested/hello.txt"
dd if=/dev/urandom of="$work/seed/large.bin" bs=1M count=6 status=none
mc mb m/source m/destination >/dev/null
mc cp --recursive /seed/ m/source/in/ >/dev/null
before=$(mc ls --recursive --json m/source | sort)
printf 'MinIO seeded\n' >&2

cd "$root"
"$RB_E2E_BIN" server --bind-addr 127.0.0.1 --control-port "$control_port" >"$work/server.log" 2>&1 &
pids+=($!)
rb_wait_tcp 127.0.0.1 "$control_port" || { echo 'relay did not start' >&2; exit 1; }

run_pair() { # tag channel dest-prefix [env assignments for both peers...]
  local tag=$1 channel=$2 prefix=$3
  shift 3
  env "$@" timeout 300 "$RB_E2E_BIN" s3 source --to "127.0.0.1:$control_port" --channel "$channel" --no-udp \
    --bucket source --prefix in/ --endpoint "${source_endpoint:-http://127.0.0.1:$minio_port}" \
    --access-key minioadmin --secret-key minioadmin --path-style >"$work/$tag-source.log" 2>&1 &
  source_pid=$!
  pids+=("$source_pid")
  sleep 1
  env "$@" timeout 300 "$RB_E2E_BIN" s3 destination --to "127.0.0.1:$control_port" --channel "$channel" \
    --no-udp --yes --bucket destination --prefix "$prefix" \
    --endpoint "${destination_endpoint:-http://127.0.0.1:$proxy_port}" \
    --access-key minioadmin --secret-key minioadmin --path-style >"$work/$tag-destination.log" 2>&1 &
  destination_pid=$!
  pids+=("$destination_pid")
  set +e
  wait "$destination_pid"; destination_rc=$?
  wait "$source_pid"; source_rc=$?
  set -e
}

# T-S3-STALL-TOKEN. Segments of 1 500 objects: each segment's verification
# lists its own key range, over more than one page.
start_proxy token-proxy token,get-once,slow-put
started=$SECONDS
run_pair token stall-token out/ RUST_BACKUP_S3_RESPONSE_TIMEOUT=3 RUST_BACKUP_TEST_SEGMENT_ITEMS=1500
elapsed=$((SECONDS - started))
if (( destination_rc != 0 || source_rc != 0 )); then
  echo "FAIL: the run failed (source $source_rc, destination $destination_rc)" >&2
  exit 1
fi
rb_assert_formal_verification "$work/token-source.log" "$work/token-destination.log"
grep -q 'segments, each verified' "$work/token-destination.log"
mc diff --quiet m/source/in/ m/destination/out/
[[ "$before" == "$(mc ls --recursive --json m/source | sort)" ]]
# The faults were applied, and survived the way they must be.
token_stalls=$(grep -c 'STALL GET .*continuation-token' "$work/token-proxy.log" || true)
(( token_stalls >= 2 )) || { echo "FAIL: only $token_stalls token pages were stalled" >&2; exit 1; }
rb_strip_ansi <"$work/token-destination.log" \
  | grep "S3 listing: the server left a page unanswered for 3s; asking afresh from the last key received, without the server's continuation token" >/dev/null \
  || { echo 'FAIL: no warning for the page asked afresh' >&2; exit 1; }
grep -q 'STALL GET /destination/out/' "$work/token-proxy.log" \
  || { echo 'FAIL: the read-back GET was not stalled' >&2; exit 1; }
# The 6 MiB object's first part alone took about 10 s to send, three times
# the response timeout: uploads are not cut by it.
grep -q 'PASS PUT /destination/out/large.bin?.*partNumber=1' "$work/token-proxy.log"
printf 'PASS T-S3-STALL-TOKEN (%ss, %s token pages asked afresh)\n' "$elapsed" "$token_stalls"

# T-S3-STALL-ALL: nothing is listed, ever. The destination's preflight lists
# its scope, so the run must fail there: four requests of 2, 4, 8 and 16 s
# and the pauses between them (1 s, 2 s, 4 s), not 24 hours.
start_proxy all-proxy lists
started=$SECONDS
run_pair all stall-all never/ RUST_BACKUP_S3_RESPONSE_TIMEOUT=2
elapsed=$((SECONDS - started))
if (( destination_rc == 0 || source_rc == 0 )); then
  echo "FAIL: a destination that cannot list succeeded (source $source_rc, destination $destination_rc)" >&2
  exit 1
fi
(( destination_rc != 124 )) || { echo 'FAIL: the destination hung until timeout(1) killed it' >&2; exit 1; }
(( elapsed < 120 )) || { echo "FAIL: the failure took ${elapsed}s" >&2; exit 1; }
rb_strip_ansi <"$work/all-destination.log" \
  | grep 'S3 listing of "never/" stalled: the server left 4 requests for the same page unanswered, the last for 16s' >/dev/null \
  || { echo 'FAIL: the destination does not name the stalled listing' >&2; exit 1; }
[[ $(grep -c ' STALL GET ' "$work/all-proxy.log") -ge 4 ]]
[[ "$before" == "$(mc ls --recursive --json m/source | sort)" ]]
if [[ -n $(mc ls --recursive m/destination/never/ 2>/dev/null) ]]; then
  echo 'FAIL: the failed run wrote to the destination' >&2
  exit 1
fi
printf 'PASS T-S3-STALL-ALL (failed in %ss)\n' "$elapsed"

# T-S3-STALL-LOAD: the source lists through a server slow under the
# listing's load; the destination writes to MinIO directly.
start_proxy load-proxy load
started=$SECONDS
source_endpoint="http://127.0.0.1:$proxy_port" destination_endpoint="http://127.0.0.1:$minio_port" \
  run_pair load stall-load load/ RUST_BACKUP_S3_RESPONSE_TIMEOUT=2
elapsed=$((SECONDS - started))
if (( destination_rc != 0 || source_rc != 0 )); then
  echo "FAIL: the run failed (source $source_rc, destination $destination_rc)" >&2
  exit 1
fi
rb_assert_formal_verification "$work/load-source.log" "$work/load-destination.log"
mc diff --quiet m/source/in/ m/destination/load/
[[ "$before" == "$(mc ls --recursive --json m/source | sort)" ]]
rb_strip_ansi <"$work/load-source.log" \
  | grep "S3 listing: the server is slow to answer under the listing's load; 8 request(s) at a time from now on, instead of 16" >/dev/null \
  || { echo 'FAIL: the listing did not cut its requests in flight' >&2; exit 1; }
peak=$(sed -n 's/.* LOAD \([0-9]*\) .*/\1/p' "$work/load-proxy.log" | sort -n | tail -n 1)
(( peak >= 16 )) || { echo "FAIL: the listing never had 16 requests in flight ($peak)" >&2; exit 1; }
printf 'PASS T-S3-STALL-LOAD (%ss, up to %s listing requests in flight at first)\n' "$elapsed" "$peak"

# T-S3-STALL-SOURCE: the source's parallel listing is never answered. Its
# analysis fails (four requests of 1, 2, 4 and 8 s), and the destination,
# which has opened its plan stream, is told why.
start_proxy early-proxy delimited
started=$SECONDS
source_endpoint="http://127.0.0.1:$proxy_port" destination_endpoint="http://127.0.0.1:$minio_port" \
  run_pair early stall-early early/ RUST_BACKUP_S3_RESPONSE_TIMEOUT=1
elapsed=$((SECONDS - started))
(( source_rc == 1 )) || { echo "FAIL: the source exited $source_rc, not 1" >&2; exit 1; }
(( destination_rc == 1 )) || { echo "FAIL: the destination exited $destination_rc, not 1" >&2; exit 1; }
rb_strip_ansi <"$work/early-destination.log" \
  | grep 'the source stopped before sending its plan: .*S3 listing of "in/" stalled' >/dev/null \
  || { echo "FAIL: the destination does not give the source's reason" >&2; exit 1; }
if rb_strip_ansi <"$work/early-destination.log" | grep 'expected Plan frame' >/dev/null; then
  echo 'FAIL: the destination reports a closed plan stream' >&2
  exit 1
fi
[[ "$before" == "$(mc ls --recursive --json m/source | sort)" ]]
if [[ -n $(mc ls --recursive m/destination/early/ 2>/dev/null) ]]; then
  echo 'FAIL: the failed run wrote to the destination' >&2
  exit 1
fi
printf 'PASS T-S3-STALL-SOURCE (failed in %ss)\n' "$elapsed"
