#!/usr/bin/env bash
# Full local matrix. Network-namespace scripts require a sudoers rule for each
# exact absolute script path; database matrices are opt-in because they pull images.
set -u
root=$(cd "$(dirname "$0")/.." && pwd)
passed=0; failed=0; skipped=0
# Exit 77 means the script could not run its subject on this host at all (for
# example a MongoDB major the running kernel refuses). That is neither a pass
# nor a failure, and it must stay visible.
run() {
  local rc=0
  "$@" || rc=$?
  case $rc in
    0) printf 'PASS: %s\n' "$*"; passed=$((passed + 1)) ;;
    77) printf 'SKIP: %s — the script reported an environment limit\n' "$*"; skipped=$((skipped + 1)) ;;
    *) printf 'FAIL: %s\n' "$*" >&2; failed=$((failed + 1)) ;;
  esac
}
cd "$root" || exit
run bash e2e/resource_hygiene_check.sh
run bash e2e/relay_smoke.sh
run env RUST_BACKUP_E2E_CARRIERS=4 bash e2e/relay_smoke.sh
run env RUST_BACKUP_E2E_TLS=1 bash e2e/relay_smoke.sh
run env RUST_BACKUP_E2E_TLS=1 RUST_BACKUP_E2E_CARRIERS=4 bash e2e/relay_smoke.sh
run bash e2e/session_two_targets.sh
run bash e2e/fault_matrix.sh
run bash e2e/s3_minio_test.sh
run bash e2e/s3_stalled_requests.sh
run bash e2e/dangerous_skip_verify.sh filesystem s3
if [[ ${RUST_BACKUP_PRIVILEGED:-0} == 1 ]]; then
  run sudo -n "$root/e2e/filesystem_netns_test.sh"
  run sudo -n "$root/e2e/filesystem_matrix.sh"
  run sudo -n "$root/e2e/filesystem_disk_full.sh"
  run sudo -n "$root/e2e/transport_netns_test.sh"
  run sudo -n "$root/e2e/bandwidth_netem.sh"
else
  printf 'SKIP: privileged netns/bandwidth tests (set RUST_BACKUP_PRIVILEGED=1)\n'
fi
if [[ ${RUST_BACKUP_FULL_DB_MATRIX:-0} == 1 ]]; then
  run bash e2e/postgres_introspect.sh 16
  run bash e2e/postgres_matrix.sh 10 12 14 16 18 19
  run bash e2e/postgres_matrix.sh 10:18 12:16 14:17 16:18 10:19 18:19
  run bash e2e/mongodb_matrix.sh 4 5 6 7 8 9
  run bash e2e/mongodb_matrix.sh 4:8 5:7 6:8 4:9 8:9
  run bash e2e/dangerous_skip_verify.sh postgres mongodb
else
  printf 'SKIP: PostgreSQL/MongoDB version matrices (set RUST_BACKUP_FULL_DB_MATRIX=1)\n'
fi
printf 'e2e summary: %d passed, %d failed, %d skipped\n' "$passed" "$failed" "$skipped"
(( failed == 0 ))
