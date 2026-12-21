"""Opt-in: the reported results on real stores, at reduced size.

    TIEBREAK_LIVE=1 python3 -m pytest -q tests/test_live_stores.py        # about 30 minutes, one store at a time

Every case starts one store on its fixed local port, runs one runner with few rounds and reads the result file. A
"defect" case must show the defect at least once; a "control" case must show none. The round counts make a miss
unlikely (under 1 %) even if the defect showed at half the measured rate. They test that a defect is
present, they do not measure its rate. A store that is not installed on this machine is skipped, not failed. Run
nothing else on the machine meanwhile, and on a laptop use mains power: the races depend on timing.
"""

import glob
import json
import os
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
pytestmark = pytest.mark.skipif(os.environ.get("TIEBREAK_LIVE") != "1",
                                reason="starts real stores; set TIEBREAK_LIVE=1 to run")


def experiment(tmp_path, name, *args, timeout=1800):
    """Run one runner; return (exit code, result file as a dict). Exit code 3 means the store is not available."""
    env = {**os.environ, "TIEBREAK_RESULTS_DIR": str(tmp_path)}
    r = subprocess.run([sys.executable, "-m", f"tiebreak.experiments.{name}", *args], cwd=ROOT, env=env,
                       capture_output=True, text=True, timeout=timeout)
    if r.returncode == 3 or "StoreUnavailable" in r.stderr or "invalid choice" in r.stderr:
        pytest.skip((r.stderr.strip().splitlines() or r.stdout.strip().splitlines() or ["store not available"])[-1][:200])
    files = [f for f in glob.glob(str(tmp_path / "*" / "*.json"))]
    assert len(files) == 1, r.stdout[-1500:] + r.stderr[-1500:]
    with open(files[0], encoding="utf-8") as f:
        data = json.load(f)
    assert data["run"]["status"] == "complete", r.stdout[-1500:] + r.stderr[-1500:]
    for power in _all(data, "power"):
        assert not power or power["source"] == "ac", "on battery: timing results are not comparable"
    return r.returncode, data


def _all(obj, name, out=None):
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


# store, runner arguments, True if a defect was reported in these cells
MATRIX = [
    ("minio", ["--workloads", "create", "cas", "mixed", "--rounds", "10"], False),
    ("minio-pools", ["--workloads", "create", "cas", "--rounds", "10"], True),                         # K2, K3
    ("seaweedfs-4.51", ["--workloads", "create", "--via", "multipart", "--rounds", "10"], True),       # K1
    ("seaweedfs", ["--workloads", "create", "--via", "multipart", "--rounds", "10"], False),           # K1 fixed in 4.52
    ("seaweedfs", ["--workloads", "cdelete", "--versioning", "enabled", "--rounds", "10"], True),      # N1
    ("seaweedfs", ["--workloads", "cdelete", "--versioning", "off", "--rounds", "10"], False),         # N1 needs versions
    ("seaweedfs-fix-latest", ["--workloads", "create", "cas", "cdelete", "--rounds", "10"], False),
    ("seaweedfs-4.54", ["--workloads", "create", "cas", "cdelete", "--rounds", "10"], False),          # released fix
    ("versity", ["--workloads", "create", "cas", "--rounds", "10"], False),
    ("versity", ["--workloads", "cdelete", "--rounds", "10"], True),
    ("garage", ["--workloads", "create", "cas", "--versioning", "off", "--rounds", "5"], True),        # K4
    ("rustfs-1.0.4", ["--workloads", "churn", "--versioning", "enabled", "suspended", "--rounds", "10"], True),  # K6
    ("rustfs", ["--workloads", "churn", "--versioning", "enabled", "suspended", "--rounds", "10"], False),
    ("cloudserver", ["--workloads", "create", "--via", "single", "--rounds", "5"], True),
    ("ceph", ["--workloads", "create", "cas", "--versioning", "enabled", "--rounds", "5"], True),      # C1, C2
]


@pytest.mark.parametrize("store, args, defect", MATRIX, ids=[f"{s}:{'+'.join(a[1:a.index('--rounds')])}" for s, a, _ in MATRIX])
def test_linearizability_matrix(tmp_path, store, args, defect):
    _code, data = experiment(tmp_path, "concurrency", "--stores", store, *args)
    cells = data[store]["cells"]
    evaluated = sum(c["evaluable_rounds"] for c in cells)
    flagged = sum(c["non_linearizable_rounds_lenient"] for c in cells)
    assert evaluated > 0
    assert (flagged > 0) if defect else (flagged == 0), f"{flagged} of {evaluated} rounds flagged (lenient model)"


def test_the_exit_code_reports_a_violation(tmp_path):
    code, _data = experiment(tmp_path, "concurrency", "--stores", "seaweedfs-4.51", "--workloads", "create", "--via",
                             "multipart", "--versioning", "off", "--rounds", "10", "--fail-on", "lenient")
    assert code == 1


@pytest.mark.parametrize("store, defect", [("seaweedfs", True), ("seaweedfs-fix-versioned-conditional-delete", False),
                                           ("seaweedfs-fix-latest", False), ("seaweedfs-4.54", False), ("minio", None)])
def test_conditional_delete_probe_and_its_controls(tmp_path, store, defect):
    _code, data = experiment(tmp_path, "conditional_delete", "--stores", store, "--rounds", "20")
    cells = {c["versioning"]: c for c in data[store]["cells"]}
    multi = {mode: sum(c[k]["rounds_with_multiple_successful_deletes"] for k in ("concurrent_2", "concurrent_4", "concurrent_8"))
             for mode, c in cells.items()}
    if defect is None:  # MinIO ignores the condition (K5): the wrong-ETag control itself must fail
        assert all(c["wrong_etag_control"]["rounds_where_wrong_etag_delete_succeeded_or_object_lost"] > 0 for c in cells.values())
        return
    for c in cells.values():  # the controls hold on the defective build too: one request at a time is answered correctly
        assert c["wrong_etag_control"]["rounds_where_wrong_etag_delete_succeeded_or_object_lost"] == 0
        assert all(first == "ok" and second != "ok" for first, second in (k.split("->") for k in c["sequential"]))
    assert multi["off"] == 0
    assert (multi["enabled"] > 0) if defect else (multi["enabled"] == multi["suspended"] == 0), multi


@pytest.mark.parametrize("store, defect", [("versity", True), ("minio", False), ("seaweedfs", False)])
def test_acknowledged_upload_that_races_a_delete(tmp_path, store, defect):
    _code, data = experiment(tmp_path, "replication", "--store", store, "--experiment", "lost_version", "--trials", "1",
                             "--rounds", "100")
    cell = data["cells"][0]
    assert cell["rounds"] >= 90
    assert (cell["events"] > 0) if defect else (cell["events"] == 0), f"{cell['events']} of {cell['rounds']} uploads lost"


# how many of the 14 single-request checks each build answers as Amazon S3 does (the conformance results). Two-pool
# MinIO scores 7 or 8: its multipart check depends on the pool an object lands in (6 of 20 runs failed it).
CONFORMANCE = {"versity": {14}, "seaweedfs-4.51": {13}, "seaweedfs": {13}, "rustfs": {13}, "ceph": {10},
               "rustfs-1.0.4": {10}, "minio": {8}, "minio-pools": {7, 8}, "cloudserver": {5}, "garage": {4}}


@pytest.mark.parametrize("store", list(CONFORMANCE))
def test_single_request_conformance_is_what_table_4_says(tmp_path, store):
    _code, data = experiment(tmp_path, "conformance_checks", "--stores", store)
    checks = data[store]["checks"]
    assert len(checks) == 14
    assert sum(1 for c in checks if c["ok"]) in CONFORMANCE[store], [c["id"] for c in checks if not c["ok"]]


def test_object_lock_model_finds_every_seeded_fault_and_nothing_on_the_unmodified_store(tmp_path):
    _code, data = experiment(tmp_path, "object_lock_controls", "--store", "minio")
    assert data["negative_control_clean"] is True
    assert data["detected"] == data["positive_controls"] == 7


@pytest.mark.parametrize("store", ["minio", "versity", "seaweedfs", "rustfs"])
def test_object_lock_search_finds_no_safety_violation(tmp_path, store):
    _code, data = experiment(tmp_path, "object_lock", "--stores", store, "--examples", "40", "--steps", "12", "--seeds", "0")
    result = data[store]
    assert result["searches_completed"] == 1 and result["safety_classes"] == []


def test_crash_runs_lose_no_acknowledged_write_on_minio(tmp_path):
    _code, data = experiment(tmp_path, "crash_restart", "--stores", "minio", "--trials", "3")
    result = data["minio"]
    assert result["trials_conclusive"] == 3 and result["non_linearizable_keys_lenient"] == 0


def test_the_demo_checks_its_own_claims_on_real_stores(tmp_path):
    r = subprocess.run([sys.executable, "-m", "tiebreak", "demo", "--check", "--no-color"], cwd=ROOT,
                       env={**os.environ, "TIEBREAK_RESULTS_DIR": str(tmp_path)}, capture_output=True, text=True,
                       timeout=1800)
    if r.returncode == 2:
        pytest.skip(r.stdout.strip().splitlines()[-1][:200])
    assert r.returncode == 0, r.stdout[-3000:]


@pytest.mark.parametrize("store, script, rounds, observed", [
    ("seaweedfs", "repro/seaweedfs_12619_conditional_delete.py", "30", 1),
    ("seaweedfs-fix-latest", "repro/seaweedfs_12619_conditional_delete.py", "30", 0),
    ("versity", "repro/versity_2200_lost_version.py", "100", 1),
])
def test_standalone_reproduction_scripts(store, script, rounds, observed):
    from tiebreak.core import stores
    if store not in stores.STARTERS:
        pytest.skip(f"{store} is not built on this machine")
    try:
        with stores.running(stores.STARTERS[store]) as s:
            env = {**os.environ, "S3_ACCESS_KEY": s.endpoint.access_key, "S3_SECRET_KEY": s.endpoint.secret_key}
            r = subprocess.run([sys.executable, script, s.endpoint.url, rounds], cwd=ROOT, env=env, capture_output=True,
                               text=True, timeout=900)
    except stores.StoreUnavailable as exc:
        pytest.skip(str(exc)[:200])
    assert r.returncode == observed, r.stdout[-1500:] + r.stderr[-1500:]
    assert "VERDICT:" in r.stdout and "clean-up: removed" in r.stdout
