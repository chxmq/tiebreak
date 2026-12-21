#!/bin/bash
# Fetch the third-party test suites at the exact commits recorded in pins.json ("suites") and create the
# virtualenvs that tiebreak/experiments/existing_suites.py expects.
#
# Usage: bash scripts/fetch_suites.sh            (needs network: github.com, PyPI, the Go module proxy)
#
# Result:
#   build/third_party/ceph-s3-tests      ceph/s3-tests          -> venv build/venvs/s3tests  (suite "s3tests")
#   build/third_party/msst-s3            linux-kdevops/msst-s3  -> venv build/venvs/msst     (suites "msst", "msst_numbered")
#   build/third_party/versitygw-v1.11.0  versity/versitygw      -> Go modules in the local module cache, so that
#                                                                  experiments/practitioner_race.py runs offline
# existing_suites.py runs each suite from its checkout with the venv's python (`python -m pytest ...`); the suites
# are not installed into the venvs.
#
# Each venv is built from the suite's own requirements.txt, constrained to the package versions recorded in
# pins.json. pins.json has no package hashes, so this pins versions only. An existing checkout is kept if it is at
# the pinned commit; otherwise the script stops. An existing venv is kept as it is.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PY="${PY:-python3}"

die() { echo "error: $*" >&2; exit 1; }

"$PY" -c 'import sys; sys.exit(0 if sys.version_info[:2] == (3, 12) else 1)' \
  || echo "warning: $PY is not CPython 3.12; the recorded venvs used 3.12.13" >&2

# pin <suite> <field>: one field of pins.json "suites"
pin() {
  "$PY" -c 'import json, sys; print(json.load(open("pins.json"))["suites"][sys.argv[1]][sys.argv[2]])' "$1" "$2"
}

# checkout <suite>: clone pins.json's url at its commit into its dir, by commit, and verify
checkout() {
  local name="$1" url commit dir have tmp
  url="$(pin "$name" url)"
  commit="$(pin "$name" commit)"
  dir="$(pin "$name" dir)"
  [[ "$commit" =~ ^[0-9a-f]{40}$ ]] || die "pins.json: bad commit for $name"
  if [ -d "$dir" ]; then
    have="$(git -C "$dir" rev-parse HEAD)"
    [ "$have" = "$commit" ] || die "$dir is at $have, pins.json says $commit; move it away and run again"
    if [ -n "$(git -C "$dir" status --porcelain)" ]; then
      echo "note: $dir has local changes:" >&2
      git -C "$dir" status --porcelain >&2
    fi
    echo "kept $dir at $commit"
    return
  fi
  mkdir -p "$(dirname "$dir")"
  tmp="$dir.partial.$$"
  git init -q "$tmp"
  git -C "$tmp" remote add origin "$url"
  git -C "$tmp" fetch -q --depth 1 origin "$commit" || { rm -rf "$tmp"; die "fetch of $url $commit failed"; }
  git -C "$tmp" checkout -q --detach FETCH_HEAD
  have="$(git -C "$tmp" rev-parse HEAD)"
  [ "$have" = "$commit" ] || { rm -rf "$tmp"; die "$url gave $have, expected $commit"; }
  mv "$tmp" "$dir"
  echo "fetched $dir at $commit"
}

# venv <suite> <venv dir>: create the venv from the suite's requirements.txt, constrained to pins.json
venv() {
  local name="$1" venv="$2" dir constraints
  dir="$(pin "$name" dir)"
  if [ -x "$venv/bin/python" ]; then
    echo "kept $venv"
  else
    constraints="$(mktemp)"
    "$PY" -c 'import json, sys
for k, v in json.load(open("pins.json"))["suites"][sys.argv[1]]["venv_packages"].items():
    print(f"{k}=={v}")' "$name" > "$constraints"
    "$PY" -m venv "$venv"
    "$venv/bin/python" -m pip install -q -r "$dir/requirements.txt" -c "$constraints" \
      || { rm -f "$constraints"; die "pip install failed for $venv"; }
    rm -f "$constraints"
    echo "created $venv"
  fi
  # report any difference from the recorded venv
  "$venv/bin/python" -m pip freeze | "$PY" -c 'import json, re, sys
want = json.load(open("pins.json"))["suites"][sys.argv[1]]["venv_packages"]
norm = lambda n: re.sub(r"[-_.]+", "-", n).lower()
have = {norm(l.split("==")[0]): l.split("==")[1].strip() for l in sys.stdin if "==" in l}
want = {norm(k): v for k, v in want.items()}
diff = sorted(k for k in set(want) | set(have) if want.get(k) != have.get(k))
for k in diff:
    print(f"  {k}: pinned {want.get(k)}, installed {have.get(k)}")
print("venv matches pins.json" if not diff else f"venv differs from pins.json in {len(diff)} package(s)")' "$name"
}

checkout ceph-s3-tests
venv ceph-s3-tests build/venvs/s3tests

checkout msst-s3
venv msst-s3 build/venvs/msst

# Versity's Go race test: practitioner_race.py runs it with GOPROXY=off, so its modules must be cached first.
checkout versitygw-v1.11.0
(cd "$(pin versitygw-v1.11.0 dir)" && go mod download)
echo "Go modules for versitygw cached in $(go env GOMODCACHE)"
