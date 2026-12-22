"""The exact result files behind every reported number.

results/manifest.json maps a short key to one result file (path relative to the project root) and its SHA-256.
Figures and numbers are computed ONLY from the files named there, never from "the newest file in a folder", so
adding a run to results/ cannot silently change a reported number.

    python3 analysis/manifest.py propose     # print a manifest built from the newest suitable files
    python3 analysis/manifest.py freeze      # write it to results/manifest.json (review the diff first)
    python3 analysis/manifest.py verify      # check that every file exists and matches its checksum
"""

from __future__ import annotations

import glob
import hashlib
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MANIFEST = os.path.join(ROOT, "results", "manifest.json")

# key -> (glob under results/, predicate on the loaded JSON or None). The newest matching file is proposed.
STORES = ["minio", "minio-pools", "seaweedfs-4.51", "seaweedfs", "seaweedfs-fix-latest", "garage", "versity",
          "rustfs-1.0.4", "rustfs", "cloudserver", "ceph"]

PLATFORMS = {
    "arm": ("aarch64", "none (Google Compute Engine VM c4a-standard-8"),
    "x86": ("x86_64", "none (Google Compute Engine VM n2-standard-8"),
    "baremetal": ("x86_64", "none (bare-metal"),
}
PLATFORM_LABELS = {"arm": "ARM VM", "x86": "x86 VM", "baremetal": "Bare metal"}
CONFORMANCE_KEYS = ("conformance", "conformance_cloudserver")
PRACTITIONER_KEYS = ("practitioner_race", "practitioner_race_cloudserver")
HISTORY_KEYS = ("crash", *(f"matrix_{store}" for store in STORES))


def platform_id(block: dict) -> str | None:
    """Identify the measurement host from one platform block."""
    for name, (machine, container) in PLATFORMS.items():
        if block.get("machine") == machine and (block.get("container") or "").startswith(container):
            return name
    return None


def _platform(host, store=None):
    def matches(d):
        if store is not None:
            d = d.get(store) or {}
        blocks = [d["platform"]] if "platform" in d else [
            v["platform"] for v in d.values() if isinstance(v, dict) and "platform" in v
        ]
        return bool(blocks) and all(platform_id(block or {}) == host for block in blocks)
    return matches


def _replication(host, detail=False, min_rounds=100):
    def matches(d):
        cells = d.get("cells", [])
        return (_platform(host)(d) and bool(cells) and
                all(c["rounds"] >= min_rounds and (not detail or "per_trial_detail" in c) for c in cells))
    return matches


def suite_inputs(summary):
    """Load the exact existing-suite summaries named and hashed by suite_diff."""
    for relative, digest in summary.get("_inputs", {}).items():
        # suite_diff names files relative to results/, with the existing_suites/ prefix.
        if os.path.dirname(relative) != "existing_suites" or not relative.endswith(".json"):
            raise ValueError(f"unexpected suite input path: {relative}")
        p = os.path.join(ROOT, "results", relative)
        with open(p, "rb") as f:
            content = f.read()
        if hashlib.sha256(content).hexdigest() != digest:
            raise ValueError(f"suite input changed: {relative}")
        yield json.loads(content)


def _arm_suite_inputs(d):
    return bool(d.get("_inputs")) and all(_platform("arm")(v) for v in suite_inputs(d))


def _practitioner(host):
    def matches(d):
        stores = d.get("stores", {})
        return (bool(stores) and ("cloudserver" in stores) == (host == "x86") and _platform(host)(d))
    return matches


SPEC: dict[str, tuple] = {
    "checker_validation": ("checker_validation/checker-validation-*.json", _platform("arm")),
    "conformance": ("conformance/conformance-v3-*.json", _platform("arm")),
    "conformance_cloudserver": ("conformance/conformance-v3-*.json", _platform("x86", "cloudserver")),
    "crash": ("crash_restart/crash-v3-*.json", _platform("arm")),
    "fix_variants": ("fix_verification/fix-variants-*.json", _platform("arm")),
    "object_lock_controls": ("object_lock/controls-minio-*.json", _platform("arm")),
    # The two batches keep their runner tags. Both run on the ARM VM.
    "object_lock_arm": ("object_lock/e5-v3-native-*.json", _platform("arm")),
    "object_lock_container": ("object_lock/e5-v3-container-*.json", _platform("arm")),
    "practitioner_race": ("practitioner_race/versity-race-test-*.json", _practitioner("arm")),
    "practitioner_race_cloudserver": ("practitioner_race/versity-race-test-*.json", _practitioner("x86")),
    "suite_differential": ("existing_suites/differential-summary.json", _arm_suite_inputs),
    "aws_oracle": ("aws_oracle/aws-oracle-*.json", None),
    "aws_object_lock_races_trial2": ("aws_object_lock_races/aws-object-lock-races-ap-southeast-2-trial2-*.json", None),
    "aws_object_lock_races_trial3": ("aws_object_lock_races/aws-object-lock-races-ap-southeast-2-trial3-*.json", None),
    "aws_object_lock_races_trial4": ("aws_object_lock_races/aws-object-lock-races-ap-southeast-2-trial4-*.json", None),
    "window_seaweedfs_fix_arm": ("timing_window/window-seaweedfs-fix-latest-cond_delete-*.json", _platform("arm")),
    "window_seaweedfs_454_arm": ("timing_window/window-seaweedfs-4.54-cond_delete-*.json", _platform("arm")),
    "rep_n1_454_arm": ("replication/cond_delete-seaweedfs-4.54-linux-*.json", _replication("arm")),
    "rep_lost_minio_arm": ("replication/lost_version-minio-linux-*.json", _replication("arm")),
    "rep_lost_seaweedfs_arm": ("replication/lost_version-seaweedfs-linux-*.json", _replication("arm")),
    "cond_delete_versity_x86": ("conditional_delete/cond-delete-*.json", _platform("x86", "versity")),
    "new_surfaces_versity_x86": ("new_surfaces/new-surfaces-*.json", _platform("x86", "versity")),
    "fix_variants_baremetal": ("fix_verification/fix-variants-*.json", _platform("baremetal")),
}

for host in PLATFORMS:
    SPEC[f"window_seaweedfs_{host}"] = ("timing_window/window-seaweedfs-cond_delete-*.json", _platform(host))
    SPEC[f"window_versity_{host}"] = ("timing_window/window-versity-put_delete-*.json", _platform(host))
    SPEC[f"rep_n1_{host}"] = ("replication/cond_delete-seaweedfs-linux-*.json", _replication(host))
    SPEC[f"rep_n1_fix_{host}"] = (
        "replication/cond_delete-seaweedfs-fix-versioned-conditional-delete-linux-*.json", _replication(host))
    SPEC[f"rep_k1_{host}"] = ("replication/multipart_create-seaweedfs-4.51-linux-*.json", _replication(host))
    SPEC[f"rep_k1_control_{host}"] = ("replication/multipart_create-seaweedfs-linux-*.json", _replication(host))
    SPEC[f"rep_lost_versity_{host}"] = ("replication/lost_version-versity-linux-*.json", _replication(host, detail=True))

    tag = "baremetal" if host == "baremetal" else "gce"
    SPEC[f"object_lock_races_{host}_sweep"] = (
        f"object_lock_races/object-lock-races-{tag}-sweep-*.json", _platform(host))
    if host != "x86":
        for trial in range(1, 6):
            SPEC[f"object_lock_races_{host}_trial{trial}"] = (
                f"object_lock_races/object-lock-races-{tag}-trial{trial}-*.json", _platform(host))
    SPEC[f"delete_vs_put_{host}"] = (f"delete_vs_put/delete-vs-put-{tag}-[0-9]*.json", _platform(host))

for trial in range(1, 6):
    SPEC[f"delete_vs_put_baremetal_repeat{trial}"] = (
        f"delete_vs_put/delete-vs-put-baremetal-repeat{trial}-*.json", _platform("baremetal"))
for version in ("1.11.0", "1.12.0"):
    SPEC[f"cond_delete_versity_{version}_baremetal"] = (
        f"conditional_delete/cond-delete-baremetal-{version}-*.json", _platform("baremetal", "versity"))
    SPEC[f"new_surfaces_versity_{version}_baremetal"] = (
        f"new_surfaces/new-surfaces-baremetal-{version}-*.json", _platform("baremetal", "versity"))

for store in STORES:
    SPEC[f"matrix_{store}"] = (f"concurrency/matrix-{store}-*.json",
                               _platform("x86" if store == "cloudserver" else "arm", store))


# AWS is the reference outside the platform batches. The suite analysis and practitioner runner
# still write JSON directly, even on re-runs, and do not require a schema-3 run block.
LEGACY_OK = {"aws_oracle", "suite_differential", *PRACTITIONER_KEYS}


def sha256(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _usable_run(d, legacy, *, require_current_schema=False):
    run = d.get("run") or {}
    # Proposals may be inspected for newer schemas. Verification requires the current schema.
    schema = run.get("schema", 0)
    current = schema == 3 if require_current_schema else schema >= 3
    return (legacy or current) and (
        not run or (run.get("status") == "complete" and run.get("suspended_s", 0) <= 2))


def matching_files(pattern, pred, *, legacy=False):
    """Yield matching (path, JSON) pairs newest first, using the filename timestamp."""
    files = sorted(glob.glob(os.path.join(ROOT, "results", pattern)),
                   key=lambda f: int((re.search(r"-(\d+)\.json$", f) or [0, 0])[1]), reverse=True)
    for f in files:
        if "superseded" in f or f.endswith(".histories.jsonl.gz"):
            continue
        try:
            with open(f, encoding="utf-8") as fh:
                d = json.load(fh)
            if _usable_run(d, legacy) and (pred is None or pred(d)):
                yield f, d
        except Exception:  # noqa: BLE001
            continue


def propose() -> dict:
    out = {}
    for key, (pattern, pred) in SPEC.items():
        chosen, _ = next(matching_files(pattern, pred, legacy=key in LEGACY_OK), (None, None))
        out[key] = {"file": os.path.relpath(chosen, ROOT), "sha256": sha256(chosen)} if chosen else None
    return out


def load() -> dict:
    return json.load(open(MANIFEST))


def path(key: str) -> str:
    """Absolute path of the result file for `key`; fails loudly if the manifest has no such entry."""
    entry = load().get(key)
    if not entry:
        raise KeyError(f"results/manifest.json has no file for '{key}'")
    return os.path.join(ROOT, entry["file"])


def data(key: str) -> dict:
    return json.load(open(path(key)))


def conformance_rows(key, result):
    """Yield each table row from its designated platform's conformance result."""
    cloudserver = key == "conformance_cloudserver"
    for store, row in result.items():
        if (store == "cloudserver") == cloudserver and isinstance(row, dict) and "checks" in row:
            yield store, row


def history_path(key: str) -> str:
    return path(key).removesuffix(".json") + ".histories.jsonl.gz"


def verify() -> int:
    """Every key has a byte-identical, usable result that still matches its selection predicate."""
    bad = 0
    manifest = load()
    for key in sorted(set(SPEC) | set(manifest)):
        entry = manifest.get(key)
        if entry is None or key not in SPEC:
            print(f"{'MISSING ' if entry is None else 'UNKNOWN '}{key}")
            bad += 1
            continue
        p = os.path.join(ROOT, entry["file"])
        state = "ok      " if os.path.exists(p) and sha256(p) == entry["sha256"] else "CHANGED "
        if state == "ok      ":
            _, pred = SPEC[key]
            try:
                with open(p, encoding="utf-8") as f:
                    d = json.load(f)
                if not _usable_run(d, key in LEGACY_OK, require_current_schema=True) or (pred is not None and not pred(d)):
                    state = "UNUSABLE"
            except (OSError, ValueError, TypeError, KeyError, AttributeError):
                state = "UNUSABLE"
        bad += state != "ok      "
        print(f"{state.strip():8s} {key}: {entry['file']}")
    return 1 if bad else 0


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "propose"
    if cmd == "verify":
        raise SystemExit(verify())
    m = propose()
    if cmd == "freeze":
        json.dump(m, open(MANIFEST, "w"), indent=1)
        print("wrote", MANIFEST)
    else:
        print(json.dumps(m, indent=1))
    missing = [k for k, v in m.items() if v is None]
    if missing:
        print("no file yet for:", ", ".join(missing), file=sys.stderr)
