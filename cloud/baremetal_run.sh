#!/bin/bash
# Run the timing-sensitive experiments on a physical Linux x86 server, without administrator rights.
#
#   bash cloud/baremetal_run.sh "<one-line machine description>" [cpu list]
#
# Expects, in the user's home folder: ~/tiebreak-run/venv (Python 3.12.13 with requirements.lock) and the store
# binaries in build/ (built on the machine itself from the pinned tags, because the cloud VMs' binaries need a newer C library; native stores only, no docker). The run is pinned to one CPU set
# (default: NUMA node 0 of a two-socket machine) so that the scheduler does not move stores across sockets, and it
# refuses to start while another user's processes load the machine, because they would distort the timings.
set -euo pipefail
cd "$(dirname "$0")/.."
desc=${1:?machine description}
cpus=${2:-0-11,24-35}
find . -type f -name '._*' -delete
py="$HOME/tiebreak-run/venv/bin/python"
if [[ -n ${EXPECT_CORE_SHA:-} ]]; then
  [[ "$("$py" -c 'from tiebreak.core.paths import harness_hash; print(harness_hash()["core_sha256"])')" == "$EXPECT_CORE_SHA" ]] \
    || { echo "core hash differs from EXPECT_CORE_SHA" >&2; exit 1; }
fi
busy=$(ps -eo user=,pcpu= | awk -v me="$USER" '$1 != me && $1 != "root" && $2 > 20 {print $1}' | sort -u | tr '\n' ' ')
load=$(cut -d' ' -f1 /proc/loadavg)
if [[ -n "$busy" ]] || awk -v l="$load" 'BEGIN{exit !(l > 2)}'; then
  echo "machine is busy (load $load; other users: ${busy:-none}); not starting" >&2; exit 1
fi
export PATH="$PWD/build/path:$PATH" TIEBREAK_BIN_DIR="$PWD/build" PYTHONDONTWRITEBYTECODE=1
export TIEBREAK_CONTAINER="none (bare-metal $desc; pinned to CPUs $cpus; load at start $load)"
export TIEBREAK_RESULTS_DIR="$PWD/results/baremetal"
run() { echo; echo "== $* ($(date +%H:%M:%S), load $(cut -d' ' -f1 /proc/loadavg))"; taskset -c "$cpus" "$py" -m "tiebreak.experiments.$@" || echo "error: $1 failed" >&2; }

run timing_window --store seaweedfs --experiment cond_delete --rounds 100
run timing_window --store versity --experiment put_delete --rounds 100
run replication --store seaweedfs --experiment cond_delete --trials 5 --rounds 50 --writers 2 8
run replication --store seaweedfs-fix-versioned-conditional-delete --experiment cond_delete --trials 5 --rounds 50 --writers 2 8
run replication --store seaweedfs-4.51 --experiment multipart_create --trials 5 --rounds 50 --writers 4
run replication --store seaweedfs --experiment multipart_create --trials 5 --rounds 50 --writers 4
run replication --store versity --experiment lost_version --trials 5 --rounds 50
run object_lock_races --stores minio seaweedfs seaweedfs-4.54 seaweedfs-4.59 versity versity-1.12.0 \
  --rounds 50 --sequential 10 --tag baremetal-sweep
for i in 1 2 3 4 5; do
  run object_lock_races --stores versity-1.12.0 seaweedfs-4.59 --families protect --protect-gaps 0 0.5 \
    --rounds 50 --sequential 5 --seed "$i" --tag "baremetal-trial$i"
done
run delete_vs_put --stores seaweedfs seaweedfs-4.54 seaweedfs-4.59 minio --rounds 30 --tag baremetal
echo "bare-metal run complete"
