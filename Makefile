# Thin wrappers around the project's existing commands. Run from the project root: `make help`.
# Every target uses relative paths only, so the space in the project path does not matter.

PY ?= python3

.PHONY: help test validate suite-diff figures manifest-check pins-check

help:
	@echo "Targets:"
	@echo "  make test            unit tests (pytest; toy server on free ports, no real store)"
	@echo "  make validate        checker validation without any store (2,000 histories, 5 rounds)"
	@echo "                       writes results/checker_validation/; set TIEBREAK_RESULTS_DIR=/some/dir to keep results/ unchanged"
	@echo "  make suite-diff      suite differential from results/existing_suites/; needs the s3-tests checkout"
	@echo "                       (scripts/fetch_suites.sh). Rewrites differential-summary.json, byte for byte the same"
	@echo "                       when the inputs are unchanged: run make manifest-check afterwards"
	@echo "  make figures         data figures (to figures/) from the files named in results/manifest.json"
	@echo "  make manifest-check  check that every file in results/manifest.json exists and matches its sha256"
	@echo "  make pins-check      compare every binary and Docker image named in pins.json with what is on this machine"
	@echo "Set PY=/path/to/python to use another interpreter (default: python3)."

test:
	$(PY) -m pytest -q tests

validate:
	$(PY) -m tiebreak.experiments.checker_validation --histories 2000 --rounds 5

suite-diff:
	@test -f build/third_party/ceph-s3-tests/s3tests/functional/test_s3.py || { echo "make suite-diff needs the s3-tests checkout: run bash scripts/fetch_suites.sh first"; exit 2; }
	$(PY) -m tiebreak.experiments.suite_diff

figures:
	$(PY) analysis/make_figures.py

manifest-check:
	$(PY) analysis/manifest.py verify

# pins-check: every object in pins.json with both "path" and "sha256" is a binary to check. $HOMEBREW_PREFIX in a
# path is replaced by the environment variable of that name (default /opt/homebrew). Missing files are skipped
# with a note; any difference makes the target fail.
define PINS_CHECK
import hashlib, json, os, sys
prefix = os.environ.get("HOMEBREW_PREFIX") or "/opt/homebrew"
def entries(node):
    if isinstance(node, dict):
        if "path" in node and "sha256" in node:
            yield node
        for value in node.values():
            yield from entries(value)
def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()
checked = differ = missing = 0
for e in entries(json.load(open("pins.json"))):
    path = e["path"].replace("$$HOMEBREW_PREFIX", prefix)
    if not os.path.isfile(path):
        missing += 1
        print("missing  " + e["path"] + "  (not on this machine; skipped)")
        continue
    checked += 1
    got = sha256(path)
    if got == e["sha256"]:
        print("ok       " + e["path"])
    else:
        differ += 1
        print("DIFFERS  " + e["path"] + "\n         pinned " + e["sha256"] + "\n         found  " + got)
# Docker images are started by tag (tiebreak/core/stores.py), so compare what each tag points to on this machine
# with the image id that produced the results.
import subprocess
for name, pin in json.load(open("pins.json"))["images"].items():
    if not isinstance(pin, dict) or not pin.get("repo_digests"):
        continue
    try:
        got = subprocess.run(["docker", "image", "inspect", "-f", "{{.Id}}", name], capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.TimeoutExpired):
        got = None
    if got is None or got.returncode != 0:
        missing += 1
        print("missing  " + name + "  (image not on this machine, or Docker not running; skipped)")
        continue
    checked += 1
    if got.stdout.strip() == pin["id"]:
        print("ok       " + name)
    else:
        differ += 1
        print("DIFFERS  " + name + "\n         pinned " + pin["id"] + "\n         found  " + got.stdout.strip()
              + "\n         pull by digest and re-tag: " + pin["repo_digests"][0])
print(f"{checked} checked, {differ} differ, {missing} missing")
sys.exit(1 if differ else 0)
endef
export PINS_CHECK

pins-check:
	@$(PY) -c "$$PINS_CHECK"
