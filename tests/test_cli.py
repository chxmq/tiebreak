"""The command-line surface: python3 -m tiebreak, the offline demo and lost_update's options.

Every test runs offline: no store is started (the demo uses the in-process toy servers on an ephemeral port), and
results go to pytest's temporary folder, never to results/.
"""

import os
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ANSI = "\x1b["


def cli(tmp_path, *args, env_extra=None, timeout=60):
    env = {**os.environ, "TIEBREAK_RESULTS_DIR": str(tmp_path), **(env_extra or {})}
    return subprocess.run([sys.executable, "-m", *args], cwd=ROOT, env=env, capture_output=True, text=True,
                          timeout=timeout)


def test_help_lists_the_commands(tmp_path):
    r = cli(tmp_path, "tiebreak", "--help")
    assert r.returncode == 0, r.stderr
    for cmd in ("smoke", "demo", "list", "stores", "run", "recheck", "validate"):
        assert f"\n  {cmd} " in r.stdout


def test_no_arguments_prints_help(tmp_path):
    r = cli(tmp_path, "tiebreak")
    assert r.returncode == 0 and "usage:" in r.stdout


def test_list_shows_every_runner(tmp_path):
    r = cli(tmp_path, "tiebreak", "list")
    assert r.returncode == 0, r.stderr
    assert "concurrency" in r.stdout and "replication" in r.stdout
    runners = [f[:-3] for f in os.listdir(os.path.join(ROOT, "tiebreak", "experiments"))
               if f.endswith(".py") and not f.startswith("_") and f != "pytest_stop_on_cascade.py"]
    names = {line.split()[0] for line in r.stdout.splitlines() if line.strip()}
    assert set(runners) <= names
    assert "_cli" not in names and "pytest_stop_on_cascade" not in names


def test_stores_lists_the_controls_without_starting_anything(tmp_path):
    r = cli(tmp_path, "tiebreak", "stores")
    assert r.returncode == 0, r.stderr
    assert "toy-durable" in r.stdout and "toy-lossy" in r.stdout


def test_unknown_experiment_exits_2_with_a_suggestion(tmp_path):
    r = cli(tmp_path, "tiebreak", "run", "no_such_experiment")
    assert r.returncode == 2
    assert len(r.stderr.strip().splitlines()) == 1
    r = cli(tmp_path, "tiebreak", "run", "concurency")
    assert r.returncode == 2 and "concurrency" in r.stderr


def test_unknown_command_exits_2(tmp_path):
    assert cli(tmp_path, "tiebreak", "frobnicate").returncode == 2


def test_offline_demo_check_passes_without_colour(tmp_path):
    r = cli(tmp_path, "tiebreak", "demo", "--offline", "--check", env_extra={"NO_COLOR": "1"})
    assert r.returncode == 0, r.stdout + r.stderr
    assert "every claim held" in r.stdout
    assert ANSI not in r.stdout and ANSI not in r.stderr


def test_demo_step_that_cannot_run_exits_2_and_names_the_step(tmp_path):
    # an unregistered store name fails before anything is started; output to a pipe must carry no colour codes
    r = cli(tmp_path, "tiebreak", "demo", "--step", "2", "--seaweedfs", "no-such-store")
    assert r.returncode == 2, r.stdout + r.stderr
    assert "step 2 could not run" in r.stdout and "recorded result" in r.stdout
    assert ANSI not in r.stdout


def test_offline_demo_rejects_a_full_demo_step(tmp_path):
    assert cli(tmp_path, "tiebreak", "demo", "--offline", "--step", "5").returncode == 2


def test_lost_update_help(tmp_path):
    r = cli(tmp_path, "tiebreak.experiments.lost_update", "--help")
    assert r.returncode == 0, r.stderr
    assert "--store" in r.stdout and "--rounds" in r.stdout
    r = cli(tmp_path, "tiebreak", "run", "lost_update", "--help")
    assert r.returncode == 0, r.stderr


def test_lost_update_rejects_an_unknown_store_before_starting_anything(tmp_path):
    r = cli(tmp_path, "tiebreak.experiments.lost_update", "no-such-store")
    assert r.returncode == 2 and "unknown store" in r.stderr


def test_smoke_keep_writes_only_to_the_results_folder_given(tmp_path):
    r = cli(tmp_path, "tiebreak", "smoke", "--keep", env_extra={"NO_COLOR": "1"})
    assert r.returncode == 0, r.stdout + r.stderr
    assert "smoke: passed" in r.stdout
    assert os.listdir(tmp_path / "checker_validation")


@pytest.mark.parametrize("flags,expected", [
    ({}, 0), ({"violation": True}, 1), ({"inconclusive": True}, 2), ({"store_failed": True}, 3),
    ({"violation": True, "inconclusive": True}, 2), ({"clean": False}, 1),
])
def test_exit_code_convention(flags, expected):
    from tiebreak.experiments._cli import exit_code
    assert exit_code(**flags) == expected


def test_use_color_honours_no_color(monkeypatch):
    from tiebreak.experiments._cli import red, use_color

    class Tty:
        def isatty(self):
            return True

    monkeypatch.delenv("NO_COLOR", raising=False)
    monkeypatch.setenv("TERM", "xterm")
    assert use_color(Tty())
    assert not use_color(Tty(), no_color=True)
    monkeypatch.setenv("NO_COLOR", "1")
    assert not use_color(Tty())
    assert red("x", Tty()) == "x"
