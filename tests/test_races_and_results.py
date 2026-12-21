"""The count-based race probes, the crash-injection controls and the result-file writer, all offline.

Each probe must stay silent on the toy server that implements conditions correctly and must flag the one that checks
a condition and then writes without holding a lock. The crash runs use the two toy servers of the controls:
one persists before it acknowledges, the other acknowledges first.
"""

import glob
import gzip
import itertools
import json
import os
import subprocess
import sys
import threading
import time
import types

import pytest

from tiebreak.core import crash, delete_race, extra_races, paths
from tiebreak.core.race import Endpoint, ensure_bucket, make_client
from tiebreak.core.stores import TOY_LOSSY_DELAY_S
from tiebreak.core.toy_s3 import ToyS3

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BUCKET = "probes"


@pytest.fixture(scope="module", params=["correct", "racy"])
def toy(request):
    with ToyS3(request.param, race_window_s=0.02) as server:
        ep = Endpoint(f"toy-{request.param}", server.endpoint)
        ensure_bucket(ep, BUCKET)
        yield request.param, ep


def test_sequential_and_wrong_etag_controls_are_clean_on_both_servers(toy):
    _mode, ep = toy
    # one client, one request at a time: the second delete finds nothing, on the racy server too
    assert delete_race.sequential(ep, BUCKET, rounds=5) == {"ok->404": 5}
    wrong = delete_race.wrong_etag_control(ep, BUCKET, rounds=5)
    assert wrong["rounds_where_wrong_etag_delete_succeeded_or_object_lost"] == 0


@pytest.mark.parametrize("probe, violations", [
    (lambda ep: delete_race.concurrent(ep, BUCKET, rounds=12), "rounds_with_multiple_successful_deletes"),
    (lambda ep: delete_race.delete_vs_update(ep, BUCKET, rounds=12), "both_succeeded"),
    (lambda ep: extra_races.copy_create(ep, BUCKET, rounds=12), "rounds_with_multiple_winners"),
])
def test_race_probes_flag_the_racy_server_and_only_that_one(toy, probe, violations):
    mode, ep = toy
    result = probe(ep)
    assert result["rounds_evaluated"] == 12 and result["rounds_with_error"] == 0
    if mode == "correct":
        assert result[violations] == 0
    else:
        assert result[violations] >= 6  # the race window is 20 ms and the requests are released together


def test_crash_controls_durable_server_is_clean_and_lossy_server_is_flagged(tmp_path):
    env = {**os.environ, "TIEBREAK_RESULTS_DIR": str(tmp_path / "results"),
           "TIEBREAK_RUN_DIR": str(tmp_path / "run")}
    r = subprocess.run([sys.executable, "-m", "tiebreak.experiments.crash_restart", "--stores", "toy-durable",
                        "toy-lossy", "--trials", "2"], cwd=ROOT, env=env, capture_output=True, text=True, timeout=180)
    if r.returncode == 3:  # the toy server process did not come up on its fixed port (seen on a hosted macOS runner)
        pytest.skip(r.stdout.strip().splitlines()[0][:200])
    assert r.returncode == 0, r.stdout[-2000:] + r.stderr[-2000:]
    (path,) = glob.glob(str(tmp_path / "results" / "crash_restart" / "*.json"))
    with open(path, encoding="utf-8") as f:
        d = json.load(f)
    assert d["run"]["status"] == "complete"
    durable, lossy = d["toy-durable"], d["toy-lossy"]
    assert durable["trials_conclusive"] == lossy["trials_conclusive"] == 2
    assert durable["non_linearizable_keys"] == 0
    assert lossy["trials_with_a_flagged_key"] == 2
    for t in durable["trials"] + lossy["trials"]:  # the kill timing is recorded for every trial
        assert 0 <= t["kill_delay_ms"] <= 2 and t["chosen_write_result"] is not None
        assert isinstance(t["chosen_write_answered_before_kill"], bool)
        assert "chosen_write_send_to_kill_ms" in t  # None only if the kill beat the request to the socket
    with gzip.open(paths.histories_path(path), "rt") as f:
        histories = [json.loads(line) for line in f]
    assert len(histories) == 16
    for h in histories:
        _assert_read_after_restart_before_writers(h)
    # A lossy key lost an acknowledged write if one acknowledged before the kill was sent less than the lossy delay
    # before it (the server persists a write that long after receiving it); every such key must be flagged. Not
    # simply all keys: on a loaded machine a key can go 0.1 s without an acknowledged write, and then it lost nothing.
    lost = [h for h in histories if h["store"] == "toy-lossy" and any(
        o["kind"] != "get" and o["result"] == "ok" and o["ret"] < h["crash_at"]
        and h["crash_at"] - o["call"] < TOY_LOSSY_DELAY_S * 1e9 for o in h["ops"])]
    assert lost and all(h["strict"] is False for h in lost)


def _assert_read_after_restart_before_writers(h):
    """Every key is read once after the restart (client 8), and no writer request starts until that read is done."""
    (post,) = [o for o in h["ops"] if o["c"] == 8]
    assert post["kind"] == "get" and post["call"] > h["crash_at"]
    resumed = [o for o in h["ops"] if o["c"] in (0, 1) and o["call"] > post["call"]]
    assert all(o["call"] > post["ret"] for o in resumed)
    assert [o["c"] for o in h["ops"]].count(9) == 1  # the final read is still there


@pytest.fixture
def toy_ep():
    with ToyS3("correct") as server:
        ep = Endpoint("toy-inprocess", server.endpoint)
        ensure_bucket(ep, BUCKET)
        yield ep


def test_crash_trigger_fires_when_the_chosen_write_is_about_to_be_sent(toy_ep):
    c = make_client(toy_ep)
    trigger = crash._Trigger(target=2)
    assert not trigger.arm(c)  # the first attempted write is not the chosen one
    c.put_object(Bucket=BUCKET, Key="trigger", Body=b"1")
    assert not trigger.fired.is_set()
    assert trigger.arm(c)
    assert not trigger.fired.is_set()  # armed, but nothing has been sent yet
    c.put_object(Bucket=BUCKET, Key="trigger", Body=b"2")
    assert trigger.fired.is_set()
    assert c._ib.hook <= trigger.at <= c._ib.sock_first  # request built and signed, socket not yet written
    first = trigger.at
    c.put_object(Bucket=BUCKET, Key="trigger", Body=b"3")
    assert trigger.at == first and not trigger.arm(c)  # it fires once


def _fake_trial(monkeypatch, ep, fail_read):
    """A crash trial on the in-process toy server, with the kill and restart replaced by a pause (the server keeps
    running). fail_read(n) decides whether the n-th read of a writer thread fails."""
    real_get, n, writes, restarts, triggers = crash._get, itertools.count(), [], [], []

    class Trigger(crash._Trigger):
        def __init__(self, target):
            super().__init__(target)
            triggers.append(self)

    def get(c, bucket, key):
        if threading.current_thread() is not threading.main_thread() and fail_read(next(n)):
            return 0, 0, "unknown", None, None, False
        return real_get(c, bucket, key)

    def write(*a, **kw):
        writes.append(1)
        return real_write(*a, **kw)

    def restart(store, on_killed):
        restarts.append(1)
        on_killed()
        time.sleep(0.2)  # writers that were mid-step reach the pause
        return 0.2

    real_write = crash._write
    monkeypatch.setattr(crash, "_get", get)
    monkeypatch.setattr(crash, "_write", write)
    monkeypatch.setattr(crash, "crash_restart", restart)
    monkeypatch.setattr(crash, "_Trigger", Trigger)
    t0 = time.time()
    r = crash.trial(types.SimpleNamespace(endpoint=ep), BUCKET, seed=0)
    return r, len(writes), len(restarts), time.time() - t0, triggers[0]


def test_crash_trial_counts_only_writes_that_are_attempted(monkeypatch, toy_ep):
    r, writes, restarts, seconds, trigger = _fake_trial(monkeypatch, toy_ep, lambda n: True)
    assert writes == trigger.count == 0 and restarts == 1 and seconds < 30  # nothing to aim at, and no 120 s wait
    assert "no attempted write reached the kill trigger" in r["inconclusive"]
    assert r["chosen_write_result"] is r["chosen_write_send_to_kill_ms"] is None
    assert r["chosen_write_answered_before_kill"] is r["trigger_to_kill_ms"] is None


def test_crash_trial_measures_the_kill_and_reads_every_key_before_writers_resume(monkeypatch, toy_ep):
    r, writes, _restarts, _seconds, trigger = _fake_trial(monkeypatch, toy_ep, lambda n: n % 5 == 0)  # 1 in 5 fail
    assert trigger.count == writes  # failed reads (no write follows) are not counted towards the kill point
    assert r["trigger_to_kill_ms"] >= r["kill_delay_ms"]
    assert "inconclusive" not in r and r["non_linearizable_keys"] == 0
    assert r["chosen_write_result"] in ("ok", "412") and 0 <= r["kill_delay_ms"] <= 2
    assert isinstance(r["chosen_write_send_to_kill_ms"], float)
    assert r["chosen_write_first_write_to_kill_ms"] >= r["chosen_write_send_to_kill_ms"]
    assert r["post_restart_reads_failed"] == r["final_reads_failed"] == 0
    for h in r["histories"]:
        _assert_read_after_restart_before_writers(h)


def _read(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def test_result_file_always_holds_the_latest_state(tmp_path, monkeypatch):
    monkeypatch.setattr(paths, "RESULTS", str(tmp_path))
    out = {"cells": []}
    with paths.ResultFile("exp", "run", out) as rf:
        first = _read(rf.path)
        assert first["run"]["status"] == "running" and first["run"]["schema"] == paths.SCHEMA
        out["cells"].append(1)
        rf.save()
        assert _read(rf.path)["cells"] == [1]  # readable after every save, never half written
    done = _read(rf.path)
    assert done["run"]["status"] == "complete" and done["run"]["ended"] and done["cells"] == [1]
    assert not glob.glob(str(tmp_path / "exp" / "*.tmp"))


def test_result_file_records_a_failed_and_an_interrupted_run(tmp_path, monkeypatch):
    monkeypatch.setattr(paths, "RESULTS", str(tmp_path))
    with pytest.raises(RuntimeError):
        with paths.ResultFile("exp", "run", {"partial": True}) as failed:
            raise RuntimeError("store went away")
    run = _read(failed.path)["run"]
    assert run["status"] == "failed" and run["error"] == "RuntimeError: store went away"
    assert _read(failed.path)["partial"] is True  # what was measured before the failure is kept
    with pytest.raises(KeyboardInterrupt):
        with paths.ResultFile("exp", "run") as stopped:
            raise KeyboardInterrupt
    assert _read(stopped.path)["run"]["status"] == "interrupted"


def test_two_runs_in_the_same_second_get_different_files(tmp_path, monkeypatch):
    monkeypatch.setattr(paths, "RESULTS", str(tmp_path))
    monkeypatch.setattr(paths.time, "time", lambda: 1_800_000_000.0)
    a, b = paths.result_file("exp", "run"), paths.result_file("exp", "run")
    assert a != b and os.path.exists(a) and os.path.exists(b)
    assert paths.histories_path(a) == a[:-len(".json")] + ".histories.jsonl.gz"
