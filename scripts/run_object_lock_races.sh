#!/bin/bash
# Concurrent Object Lock races (tiebreak/experiments/object_lock_races.py): the sweep over all stores with Object
# Lock, then five independent trials, each on a freshly started store, for the stores whose locks were not atomic.
# Needs mains power, Low Power Mode off, Docker running (RustFS, Ceph), and nothing else store-related running.
# Builds: build/bin-seaweedfs-4.54 and -4.59 (scripts/build_prefix_stores.sh), build/bin-versitygw-1.12.0 (from tag
# v1.12.0, see scripts/build_prefix_stores.sh), images rustfs/rustfs:1.0.5, quay.io/ceph/ceph:v21.2.0 and v21.2.1.
set -euo pipefail
cd "$(dirname "$0")/.."
pmset -g batt | grep -q "AC Power" || { echo "not on mains power" >&2; exit 1; }
pmset -g | grep -q "lowpowermode *1" && { echo "Low Power Mode is on" >&2; exit 1; }
RUN="python3 -m tiebreak.experiments.object_lock_races"

$RUN --stores minio seaweedfs seaweedfs-4.54 seaweedfs-4.59 versity versity-1.12.0 rustfs ceph ceph-v21.2.1 \
  --rounds 50 --sequential 10 --tag sweep

for i in 1 2 3 4 5; do
  $RUN --stores versity-1.12.0 seaweedfs-4.59 ceph-v21.2.1 --families protect --protect-gaps 0 0.5 \
    --rounds 50 --sequential 5 --seed "$i" --tag "trial$i"
done
