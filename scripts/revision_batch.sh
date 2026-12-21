#!/bin/bash
# Full re-measurement on the revised harness (November 2026). Runs one store at a time on fixed ports:
# start nothing else that uses a store while it runs. Each numbered stage can be run alone:
#   bash scripts/revision_batch.sh            # everything
#   bash scripts/revision_batch.sh 2 5        # only stages 2 and 5
# Results go to results/<experiment>/; console output of each stage to results/logs/revision-<stage>.out.
set -uo pipefail
cd "$(dirname "$0")/.."
export PYTHONDONTWRITEBYTECODE=1
P="python3 -m tiebreak.experiments"
LINUX="bash scripts/run_linux.sh python -m tiebreak.experiments"
NATIVE="minio minio-pools seaweedfs-4.51 seaweedfs seaweedfs-fix-latest garage versity"
CONTAINER="rustfs-1.0.4 rustfs ceph"
want() { [ ${#ARGS[@]} -eq 0 ] && return 0; for x in "${ARGS[@]}"; do [ "$x" = "$1" ] && return 0; done; return 1; }
stage() { echo "== stage $1: $2 ($(date '+%H:%M:%S'))"; }
run() { local n="$1"; shift; if want "$n"; then "$@" 2>&1 | tee "results/logs/revision-$n.out"; fi; }
ARGS=("$@")

s1() { stage 1 "checker validation (no store)"
  $P.checker_validation --histories 20000 --rounds 20; }
s2() { stage 2 "timing windows, native"
  $P.timing_window --store seaweedfs --experiment cond_delete --rounds 100
  $P.timing_window --store seaweedfs-fix-latest --experiment cond_delete --rounds 100
  $P.timing_window --store versity --experiment put_delete --rounds 100; }
s3() { stage 3 "replication, native: N1 and its fix, K1 and its fix, lost upload on Versity with two controls"
  $P.replication --store seaweedfs --experiment cond_delete --trials 5 --rounds 50 --writers 2 8
  $P.replication --store seaweedfs-fix-versioned-conditional-delete --experiment cond_delete --trials 5 --rounds 50 --writers 2 8
  $P.replication --store seaweedfs-4.51 --experiment multipart_create --trials 5 --rounds 50 --writers 4
  $P.replication --store seaweedfs --experiment multipart_create --trials 5 --rounds 50 --writers 4
  $P.replication --store versity --experiment lost_version --trials 5 --rounds 50
  $P.replication --store minio --experiment lost_version --trials 5 --rounds 50
  $P.replication --store seaweedfs --experiment lost_version --trials 5 --rounds 50; }
s4() { stage 4 "crash injection: toy controls, MinIO, SeaweedFS 4.53"
  $P.crash_restart --stores toy-durable toy-lossy minio seaweedfs --trials 20 --tag v3; }
s5() { stage 5 "Object Lock: seeded-fault controls, then the model on every store with Object Lock"
  $P.object_lock_controls --store minio
  $P.object_lock --stores minio versity seaweedfs seaweedfs-fix-latest --examples 150 --steps 15 --seeds 0 1 2 --tag v3-native
  $P.object_lock --stores rustfs ceph --examples 150 --steps 15 --seeds 0 1 2 --tag v3-container; }
s6() { stage 6 "single-request conformance (14 checks), every build"
  $P.conformance_checks --stores $NATIVE $CONTAINER cloudserver --tag v3; }
s7() { stage 7 "linearizability matrix, every build (histories saved)"
  for s in $NATIVE $CONTAINER; do $P.concurrency --stores "$s" --tag "$s"; done
  $P.concurrency --stores cloudserver --rounds 15 --tag cloudserver; }
s8() { stage 8 "Linux runner: the same windows and replications, conditional deletes on Versity"
  $LINUX.timing_window --store seaweedfs --experiment cond_delete --rounds 100
  $LINUX.timing_window --store versity --experiment put_delete --rounds 100
  $LINUX.replication --store seaweedfs --experiment cond_delete --trials 5 --rounds 50 --writers 2 8
  $LINUX.replication --store seaweedfs-fix-versioned-conditional-delete --experiment cond_delete --trials 5 --rounds 50 --writers 2 8
  $LINUX.replication --store seaweedfs-4.51 --experiment multipart_create --trials 5 --rounds 50 --writers 4
  $LINUX.replication --store seaweedfs --experiment multipart_create --trials 5 --rounds 50 --writers 4
  $LINUX.replication --store versity --experiment lost_version --trials 5 --rounds 50
  $LINUX.conditional_delete --stores versity --rounds 50 --tag linux
  $LINUX.new_surfaces --stores versity --rounds 30 --tag linux; }

mkdir -p results/logs
# Timings taken on battery, in Low Power Mode or across a sleep are not comparable (the first attempt at this batch
# ran with the lid closed on battery and crawled through sleep cycles). Refuse to start in that state, and keep the
# machine awake while the batch runs.
if [ "$(uname)" = Darwin ] && [ -z "${ALLOW_BATTERY:-}" ]; then
  if pmset -g batt | grep -q "Battery Power" || pmset -g | grep -q "lowpowermode *1"; then
    echo "refusing to start: connect the charger, turn Low Power Mode off and keep the lid open (or set ALLOW_BATTERY=1)"; exit 1
  fi
  if [ -z "${CAFFEINATED:-}" ]; then CAFFEINATED=1 exec caffeinate -i -s bash "$0" "$@"; fi
fi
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
if [ -z "${ALLOW_OTHER_WEED:-}" ] && { want 2 || want 3 || want 4 || want 5 || want 6 || want 7; }; then need_weed_453; fi
run 1 s1; run 2 s2; run 3 s3; run 4 s4; run 5 s5; run 6 s6; run 7 s7; run 8 s8
echo "REVISION-BATCH-DONE $(date '+%H:%M:%S')"
