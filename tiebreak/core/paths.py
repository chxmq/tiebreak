"""Project paths, derived from this file's location (no machine-specific paths), and the writing of result files.

Every result file is written through ResultFile. It is created when a run starts and rewritten after each finished
unit of work (a cell, a trial, a store), so a run that fails or is interrupted keeps what it had measured, and its
"run" block says how far it got. The same block records what produced the numbers: the command line, the versions of
the libraries, a hash of the harness code, and the platform.
"""

from __future__ import annotations

import datetime as dt
import gzip
import hashlib
import json
import os
import platform
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
BUILD = os.path.join(ROOT, "build")          # third-party sources and binaries (not versioned)
# Overridable so the same code runs inside a Linux container: binaries built for that platform, and store data on the
# container's own filesystem rather than on a bind-mounted host folder (which would change I/O behaviour).
BIN_DIR = os.environ.get("TIEBREAK_BIN_DIR", BUILD)
RUN_DIR = os.environ.get("TIEBREAK_RUN_DIR", os.path.join(BUILD, "run"))
# experiment results (JSON), one folder per experiment; overridable so that smoke tests do not add files to results/
RESULTS = os.environ.get("TIEBREAK_RESULTS_DIR", os.path.join(ROOT, "results"))
SCHEMA = 3  # 3: results written incrementally with a "run" block; gated release and socket send times


def result_file(experiment: str, stem: str) -> str:
    """A new file results/<experiment>/<stem>-<unix time>.json, created empty-but-valid. The name is never one that
    already exists: two runs that start in the same second get consecutive numbers instead of overwriting each other."""
    folder = os.path.join(RESULTS, experiment)
    os.makedirs(folder, exist_ok=True)
    stamp = int(time.time())
    while True:
        path = os.path.join(folder, f"{stem}-{stamp}.json")
        try:
            with open(path, "x") as f:
                f.write('{"run": {"status": "reserved"}}\n')
            return path
        except FileExistsError:
            stamp += 1


def _versions() -> dict:
    from importlib import metadata
    out = {}
    for pkg in ("boto3", "botocore", "s3transfer", "urllib3", "hypothesis"):
        try:
            out[pkg] = metadata.version(pkg)
        except metadata.PackageNotFoundError:
            out[pkg] = None
    return out


_HARNESS: dict | None = None


def harness_hash() -> dict:
    """SHA-256 over the source of tiebreak/core (the code every experiment shares) and of the running experiment
    module. Two results with the same hashes were produced by the same harness code."""
    global _HARNESS
    if _HARNESS is None:
        core = hashlib.sha256()
        folder = os.path.dirname(os.path.abspath(__file__))
        for name in sorted(os.listdir(folder)):
            if name.endswith(".py"):
                core.update(name.encode())
                with open(os.path.join(folder, name), "rb") as f:
                    core.update(f.read())
        _HARNESS = {"core_sha256": core.hexdigest()}
        main = getattr(sys.modules.get("__main__"), "__file__", None)
        if main and os.path.exists(main):
            with open(main, "rb") as f:
                _HARNESS["runner"] = os.path.relpath(main, ROOT) if main.startswith(ROOT) else os.path.basename(main)
                _HARNESS["runner_sha256"] = hashlib.sha256(f.read()).hexdigest()
    return _HARNESS


def _power() -> dict:
    """macOS only: power source and Low Power Mode. On battery or in Low Power Mode the CPU is throttled, which
    changes timings, so a result says under which condition it was taken."""
    if platform.system() != "Darwin":
        return {}
    import subprocess
    try:
        batt = subprocess.run(["pmset", "-g", "batt"], capture_output=True, text=True, timeout=10).stdout
        mode = subprocess.run(["pmset", "-g"], capture_output=True, text=True, timeout=10).stdout
        low = [ln.split()[-1] for ln in mode.splitlines() if "lowpowermode" in ln]
        return {"source": "battery" if "Battery Power" in batt else "ac", "low_power_mode": low[:1] == ["1"]}
    except Exception:  # noqa: BLE001
        return {}


def env_info() -> dict:
    """Where and with what a result was produced. Stored in every result file so runs on different platforms, library
    versions or harness versions can be told apart."""
    return {"os": platform.system(), "kernel": platform.release(), "machine": platform.machine(),
            "cpus": os.cpu_count(), "python": platform.python_version(),
            # set by scripts/run_linux.sh: the Linux runner is a container in a VM on the same host, with a CPU quota
            "container": os.environ.get("TIEBREAK_CONTAINER", ""),
            "cpu_quota": os.environ.get("TIEBREAK_CPU_QUOTA", ""),
            "image": os.environ.get("TIEBREAK_IMAGE", ""),
            "sandbox": os.environ.get("TIEBREAK_SANDBOX", "") == "1",
            "switch_interval_s": sys.getswitchinterval(), "power": _power(),
            "libraries": _versions(), "harness": harness_hash()}


def _now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


class ResultFile:
    """A result file that always holds the latest state of a run.

        with ResultFile("concurrency", "matrix-minio", out) as rf:
            ...change `out`...
            rf.save()            # after every finished cell

    `data` is the caller's dictionary; it is written together with a "run" block: schema, status (running, complete,
    failed or interrupted), start and end time, the command line and, on failure, the error. Writes replace the file
    in one step (temporary file, then rename), so a reader never sees half a file."""

    def __init__(self, experiment: str, stem: str, data: dict | None = None):
        self.path = result_file(experiment, stem)
        self.data = data if data is not None else {}
        self.run = {"schema": SCHEMA, "status": "running", "started": _now(), "ended": None,
                    "experiment": experiment, "argv": sys.argv[1:], "suspended_s": 0.0}
        self._t0 = (time.time(), time.monotonic())
        self.save()

    def save(self, status: str | None = None, error: str | None = None) -> None:
        if status:
            self.run["status"] = status
            if status != "running":
                self.run["ended"] = _now()
        if error:
            self.run["error"] = error
        # The monotonic clock stands still while the machine sleeps and the wall clock does not: the difference is
        # the time the run spent suspended. A run with more than a moment of it must not be used for timing.
        self.run["suspended_s"] = round(max(0.0, (time.time() - self._t0[0]) - (time.monotonic() - self._t0[1])), 1)
        tmp = self.path + ".tmp"
        with open(tmp, "w") as f:
            json.dump({**self.data, "run": self.run}, f, indent=1, default=str)
        os.replace(tmp, self.path)

    def __enter__(self) -> "ResultFile":
        return self

    def __exit__(self, exc_type, exc, _tb) -> bool:
        if exc_type is None:
            self.save("complete")
        elif exc_type is KeyboardInterrupt:
            self.save("interrupted")
        else:
            self.save("failed", f"{exc_type.__name__}: {str(exc)[:300]}")
        print(f"saved ({self.run['status']}): {self.path}", flush=True)
        return False


def histories_path(result_path: str) -> str:
    return result_path[:-5] + ".histories.jsonl.gz"


def append_histories(result_path: str, records: list[dict]) -> str:
    """Append recorded histories to <result name>.histories.jsonl.gz (one round per line), so that any verdict can be
    re-checked offline (python -m tiebreak.experiments.recheck <file>). Each call adds one gzip member; the file
    reads as a single stream."""
    path = histories_path(result_path)
    with gzip.open(path, "at") as f:
        for r in records:
            f.write(json.dumps(r, separators=(",", ":")) + "\n")
    return path


def write_histories(result_path: str, records: list[dict]) -> str:
    """Write all histories of a run at once (kept for callers that have them in memory)."""
    path = histories_path(result_path)
    with gzip.open(path, "wt") as f:
        for r in records:
            f.write(json.dumps(r, separators=(",", ":")) + "\n")
    return path
