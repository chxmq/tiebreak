"""Every runner starts, the stored histories still give the recorded verdicts, and the analysis scripts reproduce
their saved output. Nothing here starts a store or touches results/.
"""

import os
import re
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "analysis"))
import manifest  # noqa: E402

EXPERIMENTS = os.path.join(ROOT, "tiebreak", "experiments")
# runners with a command line; recheck takes file names and suite_diff takes nothing (both are covered below)
RUNNERS = sorted(f[:-3] for f in os.listdir(EXPERIMENTS) if f.endswith(".py") and not f.startswith("_")
                 and f[:-3] not in ("pytest_stop_on_cascade", "recheck", "suite_diff"))
REPRO = ("repro/seaweedfs_12619_conditional_delete.py", "repro/versity_2200_lost_version.py",
         "repro/object_lock_vs_delete.py")
KEYS = {"S3_ACCESS_KEY": "test", "S3_SECRET_KEY": "test"}


def run(*args, env=None, timeout=120):
    base = {k: v for k, v in os.environ.items() if k not in KEYS}
    return subprocess.run([sys.executable, *args], cwd=ROOT, env={**base, **(env or {})}, capture_output=True,
                          text=True, timeout=timeout)


def golden(name):
    with open(os.path.join(ROOT, "tests", "golden", name), encoding="utf-8") as f:
        return f.read()


@pytest.mark.parametrize("name", RUNNERS)
def test_every_runner_imports_and_prints_its_options(name):
    r = run("-m", f"tiebreak.experiments.{name}", "--help")
    assert r.returncode == 0, r.stderr[-1500:]
    assert r.stdout.startswith("usage:")


def test_the_list_of_runners_is_the_one_this_file_covers():
    # a new runner must be added to the tests on purpose, not by accident; the last three added are
    # object_lock_races, delete_vs_put and aws_object_lock_races
    assert len(RUNNERS) == 20, RUNNERS


def test_every_stored_history_gives_the_recorded_verdict():
    expected = {}
    for key in manifest.HISTORY_KEYS:
        d = manifest.data(key)
        if key == "crash":
            count = sum(t["keys"] for store in d.values() if isinstance(store, dict) and "trials" in store
                        for t in store["trials"])
        else:
            store = key.removeprefix("matrix_")
            count = sum(c["rounds"] for c in d[store]["cells"])
        assert count > 0, key
        path = manifest.history_path(key)
        expected[path] = expected.get(path, 0) + count
    assert len(expected) == 12
    assert sum(expected.values()) == 8_825
    r = run("-m", "tiebreak", "recheck", *expected, timeout=300)
    assert r.returncode == 0, r.stdout[-2000:] + r.stderr[-2000:]
    counts = re.findall(r"^(.+): (\d+) histories re-checked, (\d+) verdicts differ", r.stdout, re.M)
    assert len(counts) == len(expected)
    assert {path: int(n) for path, n, _differ in counts} == expected
    assert all(differ == "0" for _path, _n, differ in counts)


def test_recheck_without_a_file_explains_itself():
    assert run("-m", "tiebreak", "recheck").returncode == 2


def test_report_numbers_reproduces_its_saved_output():
    r = run("analysis/report_numbers.py")
    assert r.stdout == golden("report_numbers.txt")
    assert r.returncode == 0, r.stderr[-1500:]


def test_report_numbers_fails_when_a_result_file_is_missing(tmp_path, monkeypatch):
    import report_numbers
    monkeypatch.setattr(manifest, "load", lambda: {})
    assert report_numbers.main(["crash"]) == 1
    assert report_numbers.main(["no-such-section"]) == 2


def test_winner_count_reproduces_its_saved_output():
    r = run("analysis/winner_count.py")
    assert r.returncode == 0, r.stderr[-1500:]
    assert r.stdout == golden("winner_count.txt")


def test_manifest_verify_passes_from_the_command_line():
    assert run("analysis/manifest.py", "verify").returncode == 0


@pytest.mark.parametrize("script", REPRO)
def test_reproduction_scripts_refuse_anything_but_a_local_store_with_keys_from_the_environment(script):
    # an endpoint on another machine, without the explicit flag
    r = run(script, "http://192.0.2.10:8333", env=KEYS)
    assert r.returncode == 2 and "only talks to a store on this machine" in r.stderr
    # not a URL
    assert run(script, "127.0.0.1:8333", env=KEYS).returncode == 2
    # keys must come from the environment
    r = run(script, "http://127.0.0.1:1")
    assert r.returncode == 2 and "S3_ACCESS_KEY" in r.stderr
