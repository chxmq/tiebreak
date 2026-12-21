#!/bin/bash
# Run an Tiebreak command inside the Linux runner container (no network access; stores run inside it).
# Usage: bash scripts/run_linux.sh python -m tiebreak.experiments.replication --store seaweedfs --experiment cond_delete
#
# The store binaries are third-party code, so the container gets as little as possible: no network, no root, no
# capabilities, the project mounted read-only, and only results/ writable. A store therefore cannot change the
# harness code that later runs on the host. Store data stays on the container's own filesystem (/tmp), as before.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
docker image inspect tiebreak-linux >/dev/null 2>&1 || docker build -q -t tiebreak-linux -f "$ROOT/docker/Dockerfile.linux-runner" "$ROOT" >/dev/null
# The container runs inside Docker's Linux VM on this host. The CPU limit is a scheduler quota, not a CPU set, so the
# container still sees every host core; both facts, and the image id, are recorded in each result file (env_info).
exec docker run --rm --network none --cpus "${CPUS:-8}" \
  --user "$(id -u):$(id -g)" --cap-drop ALL --security-opt no-new-privileges --pids-limit 4096 \
  -e HOME=/tmp -e PYTHONDONTWRITEBYTECODE=1 \
  -e TIEBREAK_CONTAINER=docker-linux-vm -e TIEBREAK_CPU_QUOTA="${CPUS:-8}" \
  -e TIEBREAK_IMAGE="$(docker image inspect -f '{{.Id}}' tiebreak-linux)" \
  ${TIEBREAK_RESULTS_DIR_IN_CONTAINER:+-e TIEBREAK_RESULTS_DIR="$TIEBREAK_RESULTS_DIR_IN_CONTAINER"} \
  -v "$ROOT:/work:ro" -v "$ROOT/results:/work/results" tiebreak-linux "$@"
