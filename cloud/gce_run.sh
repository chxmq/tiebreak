#!/bin/bash
# Usage: bash cloud/gce_run.sh {arm-a|arm-b|arm-c|x86|smoke}
# Run one measurement role per VM. Smoke can precede that role on an idle VM.
set -euo pipefail
cd "$(dirname "$0")/.."

die() { printf 'error: %s\n' "$*" >&2; exit 1; }
if [[ $# != 1 ]]; then
  echo "Usage: bash cloud/gce_run.sh {arm-a|arm-b|arm-c|x86|smoke}" >&2
  exit 2
fi
role=$1
arch=$(dpkg --print-architecture)
case "$role:$arch" in
  arm-a:arm64|arm-b:arm64|arm-c:arm64|arm-extra:arm64|arm-baselines:arm64|arm-fixv:arm64|arm-checker:arm64|suites-a:arm64|suites-b:arm64|suites-c:arm64|suites-final:arm64|x86:amd64|x86-extra:amd64|smoke:arm64|smoke:amd64) ;;
  arm-a:*|arm-b:*|arm-c:*|arm-extra:*|arm-baselines:*|arm-fixv:*|arm-checker:*|suites-a:*|suites-b:*|suites-c:*|suites-final:*|x86:*|x86-extra:*|smoke:*) die "role $role cannot run on $arch" ;;
  *) die "unknown role: $role" ;;
esac

# AppleDouble files from macOS archives change the core hash.
find . -type f -name '._*' -delete
export PYTHONDONTWRITEBYTECODE=1
py="$HOME/venv/bin/python"
[[ -x "$py" ]] || die "missing $py; run cloud/gce_bootstrap.sh first"
if [[ -n ${EXPECT_CORE_SHA:-} ]]; then
  core_sha=$("$py" -c 'from tiebreak.core.paths import harness_hash; print(harness_hash()["core_sha256"])')
  [[ "$core_sha" == "$EXPECT_CORE_SHA" ]] || die "core hash differs from EXPECT_CORE_SHA"
fi

export PATH="$PWD/build/path:/usr/local/go/bin:$PATH"
export TIEBREAK_BIN_DIR="$PWD/build"
machine=$(curl --fail --silent --show-error --noproxy '*' --connect-timeout 3 --max-time 10 \
  -H 'Metadata-Flavor: Google' http://metadata.google.internal/computeMetadata/v1/instance/machine-type)
machine=${machine##*/}
[[ -n "$machine" ]] || die "GCE metadata returned an empty machine type"
export TIEBREAK_CONTAINER="none (Google Compute Engine VM $machine linux/$arch)"
# Keep the published results and suite differential intact and keep role outputs easy to collect.
export TIEBREAK_RESULTS_DIR="${TIEBREAK_RESULTS_DIR:-$PWD/results/gce/$role}"

weed_version=$(weed version)
[[ " ${weed_version%%$'\n'*} " == *" 4.53 "* ]] || die "the plain weed must be SeaweedFS 4.53"

# A failed measurement should leave its diagnostics and allow independent measurements to finish.
failed=0
run() {
  local module=$1 status
  shift
  printf '\n=='
  printf ' %q' "$module" "$@"
  printf '\n'
  if "$py" -m "tiebreak.experiments.$module" "$@"; then
    return 0
  else
    status=$?
    if (( status >= 128 )); then
      exit "$status"
    fi
    printf 'error: %s exited %s\n' "$module" "$status" >&2
    failed=1
  fi
}

# Stages 3 and 8 use this same sequence of fresh-store replication trials.
replication_common() {
  run replication --store seaweedfs --experiment cond_delete --trials 5 --rounds 50 --writers 2 8
  run replication --store seaweedfs-fix-versioned-conditional-delete --experiment cond_delete --trials 5 --rounds 50 --writers 2 8
  run replication --store seaweedfs-4.51 --experiment multipart_create --trials 5 --rounds 50 --writers 4
  run replication --store seaweedfs --experiment multipart_create --trials 5 --rounds 50 --writers 4
  run replication --store versity --experiment lost_version --trials 5 --rounds 50
}

matrix() {
  local store
  for store in "$@"; do
    run concurrency --stores "$store" --tag "$store"
  done
}

object_lock_sweep() {
  run object_lock_races \
    --stores minio seaweedfs seaweedfs-4.54 seaweedfs-4.59 versity versity-1.12.0 rustfs ceph ceph-v21.2.1 \
    --rounds 50 --sequential 10 --tag gce-sweep
}

delete_vs_put() {
  run delete_vs_put --stores seaweedfs seaweedfs-4.54 seaweedfs-4.59 minio --rounds 30 --tag gce
}

case "$role" in
  arm-a)
    # Revision stages 1–3, then the released-fix checks.
    run checker_validation --histories 20000 --rounds 20
    run timing_window --store seaweedfs --experiment cond_delete --rounds 100
    run timing_window --store seaweedfs-fix-latest --experiment cond_delete --rounds 100
    run timing_window --store versity --experiment put_delete --rounds 100
    replication_common
    run replication --store minio --experiment lost_version --trials 5 --rounds 50
    run replication --store seaweedfs --experiment lost_version --trials 5 --rounds 50
    run replication --store seaweedfs-4.54 --experiment cond_delete --trials 5 --rounds 50 --writers 2 8
    run timing_window --store seaweedfs-4.54 --experiment cond_delete --rounds 100

    suite_stores=(minio minio-pools seaweedfs-4.51 seaweedfs seaweedfs-fix-versioned-conditional-delete
                  garage versity rustfs-1.0.4 rustfs ceph)
    run existing_suites --stores "${suite_stores[@]}" --suites s3tests msst msst_numbered
    run existing_suites --stores "${suite_stores[@]}" --rerun-cascade
    run suite_diff
    run practitioner_race --stores minio minio-pools seaweedfs-4.51 seaweedfs seaweedfs-fix-latest \
      garage versity rustfs-1.0.4 rustfs ceph
    ;;
  arm-b)
    # Revision stages 4–6 and the first part of stage 7.
    run crash_restart --stores toy-durable toy-lossy minio seaweedfs --trials 20 --tag v3
    run object_lock_controls --store minio
    run object_lock --stores minio versity seaweedfs seaweedfs-fix-latest --examples 150 --steps 15 --seeds 0 1 2 --tag v3-native
    run object_lock --stores rustfs ceph --examples 150 --steps 15 --seeds 0 1 2 --tag v3-container
    run conformance_checks --stores minio minio-pools seaweedfs-4.51 seaweedfs seaweedfs-fix-latest \
      garage versity rustfs-1.0.4 rustfs ceph --tag v3
    for ((i=1; i<=20; i++)); do
      printf '\n== Two-pool MinIO conformance repeat %s/20\n' "$i"
      run conformance_checks --stores minio-pools --tag pools-repeat
    done
    matrix minio minio-pools seaweedfs-4.51 seaweedfs seaweedfs-fix-latest
    ;;
  arm-c)
    matrix garage versity rustfs-1.0.4 rustfs ceph
    object_lock_sweep
    for i in 1 2 3 4 5; do
      run object_lock_races --stores versity-1.12.0 seaweedfs-4.59 ceph-v21.2.1 --families protect --protect-gaps 0 0.5 \
        --rounds 50 --sequential 5 --seed "$i" --tag "gce-trial$i"
    done
    delete_vs_put
    ;;
  x86)
    # Revision stage 8 directly on the Linux VM, followed by the amd64-only cells and the cross-platform sweeps.
    run timing_window --store seaweedfs --experiment cond_delete --rounds 100
    run timing_window --store versity --experiment put_delete --rounds 100
    replication_common
    run conditional_delete --stores versity --rounds 50 --tag linux
    run new_surfaces --stores versity --rounds 30 --tag linux
    run conformance_checks --stores cloudserver --tag v3
    run concurrency --stores cloudserver --rounds 15 --tag cloudserver
    object_lock_sweep
    delete_vs_put
    run practitioner_race --stores cloudserver
    ;;
  arm-extra)
    # Inputs outside the stage batches: our sequential probe on every build, the fix-variant checks
    # on the fixed SeaweedFS builds, and the standalone reproduction scripts.
    run baselines --stores minio minio-pools garage seaweedfs seaweedfs-4.51 versity rustfs-1.0.4 rustfs ceph
    run fix_verification --stores seaweedfs seaweedfs-fix-versioned-conditional-delete seaweedfs-fix-latest \
      seaweedfs-4.54 seaweedfs-4.59
    "$py" scripts/run_standalone_repro.py || failed=1
    ;;
  arm-baselines)
    run baselines --stores minio minio-pools garage seaweedfs seaweedfs-4.51 versity rustfs-1.0.4 rustfs ceph
    ;;
  arm-fixv)
    run fix_verification --stores seaweedfs seaweedfs-fix-versioned-conditional-delete seaweedfs-fix-latest \
      seaweedfs-4.54 seaweedfs-4.59
    ;;
  arm-checker)
    run checker_validation --histories 20000 --rounds 20
    ;;
  suites-a|suites-b|suites-c)
    # The existing-suite runs of role arm-a, split over three VMs (same commands, fewer stores each).
    case "$role" in
      suites-a) run existing_suites --stores seaweedfs-4.51 --suites msst_numbered
                s=(seaweedfs seaweedfs-fix-versioned-conditional-delete); c=(minio minio-pools seaweedfs-4.51 "${s[@]}") ;;
      suites-b) s=(garage versity); c=("${s[@]}") ;;
      suites-c) s=(rustfs-1.0.4 rustfs ceph); c=("${s[@]}") ;;
    esac
    run existing_suites --stores "${s[@]}" --suites s3tests msst msst_numbered
    run existing_suites --stores "${c[@]}" --rerun-cascade
    ;;
  suites-final)
    # After every suite output has been gathered into this results directory.
    run suite_diff
    run practitioner_race --stores minio minio-pools seaweedfs-4.51 seaweedfs seaweedfs-fix-latest \
      garage versity rustfs-1.0.4 rustfs ceph
    ;;
  x86-extra)
    run baselines --stores cloudserver
    ;;
  smoke)
    smoke_stores=(minio seaweedfs garage versity rustfs ceph)
    if [[ "$arch" == amd64 ]]; then
      smoke_stores+=(cloudserver)
    fi
    # One unversioned, single-part create cell per family, with two writers and two rounds.
    run concurrency --stores "${smoke_stores[@]}" --rounds 2 --writers 2 --versioning off --workloads create --via single --tag smoke
    ;;
esac

if (( failed )); then
  die "role $role finished with measurement errors; see output and $TIEBREAK_RESULTS_DIR"
fi
printf '\nRole %s complete. Results in %s\n' "$role" "$TIEBREAK_RESULTS_DIR"
