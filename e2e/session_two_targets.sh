#!/usr/bin/env bash
# T-SESSION-2: two independent filesystem pairs through `run --config`.
set -euo pipefail
source "$(dirname "$0")/lib.sh"
command -v timeout >/dev/null || { echo 'ERROR: missing timeout' >&2; exit 2; }
rb_build_release

work=$(mktemp -d)
server_pid=
cleanup() { [[ -z ${server_pid:-} ]] || kill "$server_pid" >/dev/null 2>&1 || true; rm -rf "$work"; }
trap cleanup EXIT INT TERM

for pair in one two; do
  mkdir -p "$work/$pair-src" "$work/$pair-dst"
  rb_seed_filesystem_fixture "$work/$pair-src" $((1024 * 1024 + 17))
done
port=$(rb_free_port)
"$RB_E2E_BIN" server --bind-addr 127.0.0.1 --control-port "$port" --udp=false >"$work/server.log" 2>&1 &
server_pid=$!
rb_wait_tcp 127.0.0.1 "$port"

cat >"$work/session.yml" <<EOF
parallel_targets: 4
targets:
  - { module: filesystem, role: source, transport: { to: "127.0.0.1:$port", channel: one, udp: false }, params: { root: "$work/one-src" } }
  - { module: filesystem, role: destination, transport: { to: "127.0.0.1:$port", channel: one, udp: false }, params: { root: "$work/one-dst" }, auto_accept: true }
  - { module: filesystem, role: source, transport: { to: "127.0.0.1:$port", channel: two, udp: false }, params: { root: "$work/two-src" } }
  - { module: filesystem, role: destination, transport: { to: "127.0.0.1:$port", channel: two, udp: false }, params: { root: "$work/two-dst" }, auto_accept: true }
EOF
if ! timeout --foreground "${RUST_BACKUP_SESSION_TIMEOUT:-45s}" env RUST_LOG=info \
  "$RB_E2E_BIN" run --config "$work/session.yml" --parallel-targets 4 >"$work/run.log" 2>&1; then
  echo 'FAIL: parallel two-target session failed or timed out' >&2
  sed -n '1,240p' "$work/run.log" >&2
  sed -n '1,160p' "$work/server.log" >&2
  exit 1
fi
for pair in one two; do
  if [[ "$(rb_tree_digest "$work/$pair-src")" != "$(rb_tree_digest "$work/$pair-dst")" ]]; then
    echo "FAIL: $pair destination differs from source" >&2
    exit 1
  fi
done
progress_lines=$(grep -c 'target_label' "$work/run.log" || true)
if (( progress_lines < 4 )); then
  echo "FAIL: expected progress for four targets, got $progress_lines line(s)" >&2
  sed -n '1,240p' "$work/run.log" >&2
  exit 1
fi
if ! rb_assert_session_formal_verification "$work/run.log" 2; then
  echo 'FAIL: every session target must finish with formal verification and 100% progress' >&2
  sed -n '1,260p' "$work/run.log" >&2
  exit 1
fi

cat >"$work/fail-fast.yml" <<EOF
targets:
  - { module: does-not-exist, role: source, transport: { to: "127.0.0.1:$port", channel: bad, udp: false }, params: { root: "$work/one-src" } }
  - { module: filesystem, role: destination, transport: { to: "127.0.0.1:$port", channel: never, udp: false }, params: { root: "$work/never-dst" }, auto_accept: true }
EOF
if timeout --foreground 15s "$RB_E2E_BIN" run --config "$work/fail-fast.yml" --fail-fast >"$work/fail-fast.log" 2>&1; then
  echo 'FAIL: fail-fast accepted invalid first target' >&2; exit 1
fi
[[ ! -e "$work/never-dst" ]]

# T-SESSION-FAILFAST: a failed target never stops one that is running. The
# slow pair is throttled to run for seconds; the broken source fails at once.
# Under fail_fast the queued target is not started, and the slow pair still
# finishes, verified.
mkdir -p "$work/slow-src" "$work/slow-dst"
rb_seed_filesystem_fixture "$work/slow-src" $((6 * 1024 * 1024 + 5))
cat >"$work/fail-fast-running.yml" <<EOF
parallel_targets: 3
fail_fast: true
targets:
  - { module: filesystem, role: source, transport: { to: "127.0.0.1:$port", channel: slow, udp: false, max_rate: 1500000 }, params: { root: "$work/slow-src" } }
  - { module: filesystem, role: destination, transport: { to: "127.0.0.1:$port", channel: slow, udp: false }, params: { root: "$work/slow-dst" }, auto_accept: true }
  - { module: filesystem, role: source, transport: { to: "127.0.0.1:$port", channel: broken, udp: false }, params: { root: "$work/missing-src" } }
  - { module: filesystem, role: destination, transport: { to: "127.0.0.1:$port", channel: queued, udp: false }, params: { root: "$work/queued-dst" }, auto_accept: true }
EOF
if timeout --foreground 90s env RUST_LOG=info "$RB_E2E_BIN" run --config "$work/fail-fast-running.yml" \
  >"$work/fail-fast-running.log" 2>&1; then
  echo 'FAIL: a session with a broken target succeeded' >&2; exit 1
fi
if [[ "$(rb_tree_digest "$work/slow-src")" != "$(rb_tree_digest "$work/slow-dst")" ]] ||
  ! rb_assert_session_formal_verification "$work/fail-fast-running.log" 1 >/dev/null 2>&1 ||
  ! rb_strip_ansi <"$work/fail-fast-running.log" | grep -F 'fail_fast: 1 target(s) not started (target 3)' >/dev/null ||
  ! rb_strip_ansi <"$work/fail-fast-running.log" | grep -F 'not started (fail_fast: an earlier target failed)' >/dev/null ||
  [[ -e "$work/queued-dst" ]]; then
  echo 'FAIL: fail_fast interrupted a running target, or started a queued one' >&2
  rb_strip_ansi <"$work/fail-fast-running.log" | tail -40 >&2
  exit 1
fi

# T-SESSION-SEQUENTIAL: without fail_fast a sequential session tries every
# target, and names each failure.
cat >"$work/sequential.yml" <<EOF
targets:
  - { module: filesystem, role: source, transport: { to: "127.0.0.1:$port", channel: s1, udp: false }, params: { root: "$work/missing-1" } }
  - { module: filesystem, role: source, transport: { to: "127.0.0.1:$port", channel: s2, udp: false }, params: { root: "$work/missing-2" } }
EOF
if timeout --foreground 60s "$RB_E2E_BIN" run --config "$work/sequential.yml" >"$work/sequential.log" 2>&1; then
  echo 'FAIL: a sequential session of broken targets succeeded' >&2; exit 1
fi
if ! rb_strip_ansi <"$work/sequential.log" | grep -F '2 target(s) failed' >/dev/null ||
  ! rb_strip_ansi <"$work/sequential.log" | grep -E 'target 1 \(filesystem/Source\)' >/dev/null; then
  echo 'FAIL: the sequential session stopped at its first failure' >&2
  rb_strip_ansi <"$work/sequential.log" | tail -20 >&2
  exit 1
fi
echo 'T-SESSION-2 passed: parallel pairs, progress, fail-fast, running targets kept, sequential tries all'
