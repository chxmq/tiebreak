#!/bin/bash
# Repeated-trial replication of the three headline races, natively (macOS) and in the Linux runner, same parameters.
# Each trial starts a fresh store; results (with Wilson 95% CIs) go to results/replication/.
# Usage: bash scripts/replication_batch.sh [native|linux|both]   (default: both; run nothing else meanwhile)
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
TRIALS=${TRIALS:-5}
ROUNDS=${ROUNDS:-50}
PLAN=(
  "--store seaweedfs --experiment cond_delete --writers 2 8"                                     # N1, buggy 4.53
  "--store seaweedfs-fix-versioned-conditional-delete --experiment cond_delete --writers 2 8"    # N1 control: fix
  "--store versity --experiment lost_version"                                                    # Versity #2200
  "--store seaweedfs-4.51 --experiment multipart_create --writers 4"                             # SeaweedFS #12208
  "--store seaweedfs --experiment multipart_create --writers 4"                                  # #12208 control: 4.53
)
run_plan() {
  for p in "${PLAN[@]}"; do
    # shellcheck disable=SC2086
    "$@" -m tiebreak.experiments.replication $p --trials "$TRIALS" --rounds "$ROUNDS"
  done
}
# The store name "seaweedfs" is the weed on PATH, and this batch assumes that it is release 4.53, the one with the
# conditional-delete defect. A newer Homebrew release would silently turn every "defect" cell into a control.
need_weed_453() {
  local v; v="$(weed version 2>/dev/null | head -1)"
  case "$v" in *" 4.53 "*) return 0 ;; esac
  echo "refusing to start: 'weed' on PATH reports '${v:-not found}', but the batch needs SeaweedFS 4.53."
  echo "Build it (scripts/build_prefix_stores.sh) and put it first on PATH: PATH=\"\$PWD/build/bin-seaweedfs-4.53:\$PATH\""
  echo "Set ALLOW_OTHER_WEED=1 to run with this build anyway."
  exit 1
}
if [ -z "${ALLOW_OTHER_WEED:-}" ] && [ "${1:-both}" != linux ]; then need_weed_453; fi
case "${1:-both}" in
  native) run_plan python3 ;;
  linux) run_plan bash scripts/run_linux.sh python ;;
  both) run_plan python3; run_plan bash scripts/run_linux.sh python ;;
esac
echo REPLICATION-DONE
