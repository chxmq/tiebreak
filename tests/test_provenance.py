"""The published harness is the harness that produced the reported numbers.

Current measuring runs record a SHA-256 of tiebreak/core/*.py and of the experiment module that wrote them. These
tests recompute both from the working tree and compare them with the frozen results and the suite analysis inputs.
"""

import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "analysis"))
import manifest  # noqa: E402

from tiebreak.core import paths  # noqa: E402

def _all(obj, name, out=None):
    """Every value stored under `name`, anywhere in a result file."""
    out = [] if out is None else out
    if isinstance(obj, dict):
        if name in obj:
            out.append(obj[name])
        for v in obj.values():
            _all(v, name, out)
    elif isinstance(obj, list):
        for v in obj:
            _all(v, name, out)
    return out


def _measurements():
    for key in manifest.SPEC:
        d = manifest.data(key)
        if key == "suite_differential":
            # The summary binds the hashes of the raw suite runs. Those runs carry the measurement metadata.
            yield from ((key, source) for source in manifest.suite_inputs(d))
        else:
            yield key, d


def test_the_manifest_names_a_file_for_every_key_and_no_other():
    m = manifest.load()
    assert set(m) == set(manifest.SPEC)
    assert all(m.values())


def test_every_manifest_file_is_unchanged():
    assert manifest.verify() == 0


def test_core_and_runner_code_are_what_measured():
    core = paths.harness_hash()["core_sha256"]
    for key, d in _measurements():
        blocks = [h for h in _all(d, "harness") if isinstance(h, dict)]
        assert blocks or key == "aws_oracle", f"{key}: missing measuring harness metadata"
        for h in blocks:
            assert h["core_sha256"] == core, f"{key}: tiebreak/core changed since this file was measured"
            assert manifest.sha256(os.path.join(ROOT, h["runner"])) == h["runner_sha256"], f"{key}: {h['runner']} changed"


def test_runs_were_complete_on_mains_power_with_the_pinned_libraries():
    with open(os.path.join(ROOT, "requirements.lock"), encoding="utf-8") as f:
        lock = dict(line.strip().split("==") for line in f if "==" in line and not line.startswith("#"))
    for key, d in _measurements():
        run = d.get("run")
        if key not in manifest.LEGACY_OK:
            assert run and run["schema"] == 3, f"{key}: missing schema-3 run metadata"
        if run:
            assert run["status"] == "complete", key
            assert run["suspended_s"] <= 2, f"{key}: the machine slept during the run"
        for power in _all(d, "power"):
            if power:  # Linux hosts do not report a power block
                assert power == {"source": "ac", "low_power_mode": False}, key
        for libs in _all(d, "libraries"):
            for pkg in ("boto3", "botocore", "hypothesis"):
                assert libs[pkg] == lock[pkg], f"{key}: measured with {pkg} {libs[pkg]}, the lock pins {lock[pkg]}"
