"""Run the existing S3 test suites, unmodified, against each store build.

Suites (pinned clones under build/third_party, each in its own virtualenv under build/venvs):
  s3tests  ceph/s3-tests, the whole s3tests/functional/test_s3.py (optionally filtered with --s3tests-k)
  msst     linux-kdevops/msst-s3, the whole tests/ tree as pytest collects it (test_*.py files: 623 tests)
  msst_numbered  MSST-S3's numbered scripts (tests/**/NNNN.py, run by its own scripts/test-runner.py, which pytest's
           default collection skips), restricted to those that use conditional headers or threads (14 of 1,610)

Usage: python -m tiebreak.experiments.existing_suites --stores seaweedfs-4.51 seaweedfs --suites s3tests msst

Each run saves the suite's own JUnit XML plus a JSON summary of per-test outcomes to results/existing_suites/.

s3-tests cleans up by deleting every bucket with the session's prefix before each test. If one test leaves a bucket the
store cannot delete (e.g. an Object Lock test whose objects stay retained), every later test in that session fails in
setup with BucketNotEmpty, without running. --rerun-cascade re-runs exactly those tests in fresh sessions (each with a
new random bucket prefix) until each has really run, and merges the outcomes; the first-pass outcomes are kept.
Detection is decided later by differential comparison: a suite detects a bug if some test fails on the buggy build and
passes on its reference build.

The suites are third-party code. They run with a minimal environment (minimal_env: no AWS profile, keys or tokens of
the user, HOME in a fresh temporary directory), and any text they print is stored only under keys whose names start
with 'untrusted_'. Each summary records the store version, the platform, the suite commit and whether the checkout
was dirty, and the suite virtualenv's `pip freeze`.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import tempfile
import time
import xml.etree.ElementTree as ET
from urllib.parse import urlparse

from ..core.paths import BUILD, RESULTS, env_info
from ..core.stores import STARTERS, running

S3TESTS = os.path.join(BUILD, "third_party", "ceph-s3-tests")
MSST = os.path.join(BUILD, "third_party", "msst-s3")
VENV = {"s3tests": os.path.join(BUILD, "venvs", "s3tests", "bin", "python"),
        "msst": os.path.join(BUILD, "venvs", "msst", "bin", "python")}
# every s3-tests test whose name concerns the features Tiebreak covers
DEFAULT_K = ("conditional or lock or version or multipart or concurrent or delete or if_match or ifmatch "
             "or ifnonmatch or if_none_match or retention or legal_hold")


OUTCOMES = ("passed", "failed", "error", "setup_error", "skipped")
# provenance fields of a summary (see _provenance)
PROVENANCE = ("suite_commit", "suite_dirty", "suite_status", "store_version", "platform", "suite_env")

_KEEP_ENV = ("PATH", "LANG", "LC_ALL", "TMPDIR")
_CONTROL = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")
UNTRUSTED_MAX = 2000


def minimal_env(home: str, **extra: str) -> dict[str, str]:
    """Environment for a subprocess that runs third-party code. Only PATH, LANG, LC_ALL and TMPDIR are taken from our
    own environment; HOME is the given scratch directory; AWS config files and instance metadata are switched off so
    that a client without an explicit endpoint cannot pick up real credentials. `extra` adds exactly the variables
    the suite needs."""
    env = {k: os.environ[k] for k in _KEEP_ENV if k in os.environ}
    env.update({"HOME": home, "AWS_CONFIG_FILE": os.devnull, "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
                "AWS_EC2_METADATA_DISABLED": "true"})
    env.update(extra)
    return env


def untrusted(text) -> str:
    """Text chosen by code we do not control (test output, error messages): control characters removed, at most
    2,000 characters. Store it only under a key whose name starts with 'untrusted_'."""
    return _CONTROL.sub("", str(text))[:UNTRUSTED_MAX]


def git_state(path: str) -> dict:
    """The checkout's commit (short form, as in earlier result files) and whether it differs from that commit."""
    def git(*args: str) -> str:
        return subprocess.run(["git", "-C", path, *args], capture_output=True, text=True, timeout=60).stdout
    status = [untrusted(line) for line in git("status", "--porcelain").splitlines()][:50]
    return {"suite_commit": git("rev-parse", "--short", "HEAD").strip(), "suite_dirty": bool(status),
            "suite_status": status}


def venv_freeze(python: str, home: str) -> list[str]:
    """`pip freeze` of a suite's virtualenv (offline: no index, no version check)."""
    p = subprocess.run([python, "-m", "pip", "freeze", "--disable-pip-version-check"], capture_output=True, text=True,
                       timeout=60, env=minimal_env(home))
    return [untrusted(line) for line in p.stdout.splitlines() if line.strip()]


def _provenance(state: dict, store_version: str, suite_env: list[str]) -> dict:
    return {**state, "store_version": untrusted(store_version), "platform": env_info(), "suite_env": suite_env}


def _stamp(path: str) -> int:
    """The unix time in a result file name (<store>-<suite>-<unix time>.json). File modification times change on
    copy, clone or download, so they never decide which run is the latest."""
    m = re.search(r"-(\d+)\.json$", path)
    if not m:
        raise ValueError(f"result file name has no unix time: {path}")
    return int(m.group(1))


def _s3tests_conf(path: str, ep) -> None:
    u = urlparse(ep.url)
    user = (f"display_name = tiebreak\nuser_id = tiebreak\nemail = test@example.com\n"
            f"access_key = {ep.access_key}\nsecret_key = {ep.secret_key}\n")
    with open(path, "w") as f:
        f.write(f"[DEFAULT]\nhost = {u.hostname}\nport = {u.port}\nis_secure = False\nssl_verify = False\n\n"
                f"[fixtures]\nbucket prefix = ism-validation-st-{{random}}-\n"
                f"iam name prefix = s3-tests-\niam path prefix = /s3-tests/\n\n"
                f"[s3 main]\napi_name = default\n{user}\n[s3 alt]\n{user}\n"
                f"[s3 tenant]\ntenant = testx\n{user}\n[iam]\n{user}\n"
                f"[iam root]\naccount_id = RGW11111111111111111\n{user}\n"
                f"[iam alt root]\naccount_id = RGW22222222222222222\n{user}\n")


def _junit(path: str) -> dict[str, str]:
    """Per-test outcome. pytest writes a second <testcase> entry when teardown fails after the call, so entries are
    merged with precedence failed > error > setup_error > skipped > passed. setup_error means the test never ran (its
    fixture failed), which is not evidence about the store's behaviour under test."""
    rank = {"passed": 0, "skipped": 1, "setup_error": 2, "error": 3, "failed": 4}
    out: dict[str, str] = {}
    for case in ET.parse(path).getroot().iter("testcase"):
        name = f"{case.get('classname', '')}::{case.get('name')}"
        err = case.find("error")
        msg = (err.get("message") or "") if err is not None else ""
        if case.find("failure") is not None:
            o = "failed"
        elif err is not None and msg.startswith("failed on teardown") and "BucketNotEmpty" in msg:
            o = "passed"  # the test body passed; only s3-tests' own cleanup of its bucket failed
        elif err is not None and msg.startswith("failed on setup"):
            o = "setup_error"
        elif err is not None:
            o = "error"
        elif case.find("skipped") is not None:
            o = "skipped"
        else:
            o = "passed"
        if rank[o] >= rank.get(out.get(name, "passed"), 0):
            out[name] = o
    return out


def _cascaded(xml: str) -> list[str]:
    """Tests that never ran: setup failed with BucketNotEmpty while deleting an earlier test's bucket."""
    out = []
    for case in ET.parse(xml).getroot().iter("testcase"):
        err = case.find("error")
        if err is not None and "failed on setup" in (err.get("message") or "") and "BucketNotEmpty" in (
                err.get("message") or ""):
            out.append(case.get("name"))
    return out


def rerun_cascade(store: str, ep, first_json: str, timeout: int, store_version: str = "") -> dict:
    """Re-run the tests that never ran. Each session stops at its first cascade (plugin pytest_stop_on_cascade) and the
    next session, with a fresh random bucket prefix, resumes from that test.

    The top-level provenance fields describe the first pass (null where that file did not record them); the
    re-run's own provenance is under 'cascade_rerun'."""
    first = json.load(open(first_json))
    xml0 = first_json[:-5] + ".xml"
    todo = _cascaded(xml0)
    pending, sessions, merged, stuck = list(todo), 0, _junit(xml0), []
    conf = os.path.join(BUILD, "run", f"{store}-s3tests.conf")
    _s3tests_conf(conf, ep)
    state = git_state(S3TESTS)
    folder = os.path.join(os.path.dirname(first_json), "cascade_reruns", os.path.basename(first_json)[:-5])
    os.makedirs(folder, exist_ok=True)
    t0 = time.time()
    with tempfile.TemporaryDirectory(prefix="ism-suite-home-", ignore_cleanup_errors=True) as home:
        env = minimal_env(home, PYTHONPATH=os.path.dirname(os.path.abspath(__file__)), S3TEST_CONF=conf)
        while pending:
            sessions += 1
            xml = os.path.join(folder, f"session-{sessions:03d}.xml")
            cmd = [VENV["s3tests"], "-m", "pytest", "-q", "-p", "no:cacheprovider", "-p", "pytest_stop_on_cascade",
                   f"--junitxml={xml}"] + [f"s3tests/functional/test_s3.py::{t}" for t in pending]
            subprocess.run(cmd, cwd=S3TESTS, env=env, capture_output=True, text=True, timeout=timeout)
            got = _junit(xml) if os.path.exists(xml) else {}
            again = set(_cascaded(xml)) if os.path.exists(xml) else set()
            done = {name.split("::")[-1]: o for name, o in got.items() if name.split("::")[-1] not in again}
            for name, outcome in got.items():
                if name.split("::")[-1] in done:
                    merged[name] = outcome
            if not done:  # no progress even with a fresh prefix: keep the rest as errors
                stuck = pending
                break
            pending = [t for t in pending if t not in done]
        seconds = round(time.time() - t0)
        suite_env = venv_freeze(VENV["s3tests"], home)
    counts = {o: sum(1 for v in merged.values() if v == o) for o in OUTCOMES}
    summary = {**first, "counts": counts, "outcomes": merged, "outcomes_first_pass": first["outcomes"],
               "counts_first_pass": first["counts"],
               "cascade_rerun": {"tests": len(todo), "sessions": sessions, "still_cascaded": len(stuck),
                                 "seconds": seconds, **_provenance(state, store_version, suite_env)}}
    if "pytest_tail" in summary:  # first pass written before the untrusted_ naming
        summary["untrusted_pytest_tail"] = [untrusted(x) for x in summary.pop("pytest_tail")]
    for key in PROVENANCE:
        summary.setdefault(key, None)
    out = os.path.join(os.path.dirname(first_json), f"{store}-s3tests-{int(time.time())}.json")
    json.dump(summary, open(out, "w"), indent=1)
    return summary


def msst_numbered_files() -> list[str]:
    """Numbered MSST scripts that could bear on this study: they use conditional headers or threads."""
    import glob as _g
    import re as _re
    out = []
    for f in sorted(_g.glob(os.path.join(MSST, "tests", "**", "[0-9]*.py"), recursive=True)):
        if _re.search(r"IfMatch|IfNoneMatch|If-Match|If-None-Match|ThreadPoolExecutor|threading", open(f).read()):
            out.append(os.path.relpath(f, MSST))
    return out


def run_suite(suite: str, store: str, ep, k: str, timeout: int, store_version: str = "") -> dict:
    folder = os.path.join(RESULTS, "existing_suites")
    os.makedirs(folder, exist_ok=True)
    stamp = int(time.time())
    xml = os.path.join(folder, f"{store}-{suite}-{stamp}.xml")
    cwd = S3TESTS if suite == "s3tests" else MSST
    python = VENV["s3tests"] if suite == "s3tests" else VENV["msst"]
    state = git_state(cwd)  # the checkout as it was before the run
    msst_env = {"S3_ENDPOINT": ep.url, "S3_ACCESS_KEY": ep.access_key, "S3_SECRET_KEY": ep.secret_key,
                "S3_REGION": ep.region}
    with tempfile.TemporaryDirectory(prefix="ism-suite-home-", ignore_cleanup_errors=True) as home:
        if suite == "s3tests":
            conf = os.path.join(BUILD, "run", f"{store}-s3tests.conf")
            os.makedirs(os.path.dirname(conf), exist_ok=True)
            _s3tests_conf(conf, ep)
            env = minimal_env(home, S3TEST_CONF=conf)
            cmd = [python, "-m", "pytest", "s3tests/functional/test_s3.py", "-q",
                   "-p", "no:cacheprovider", f"--junitxml={xml}"] + (["-k", k] if k else [])
        elif suite == "msst_numbered":
            # numeric file names are not importable as packages: use importlib mode, MSST's own rootdir and conftest,
            # and no ini file from a parent directory. MSST's runner puts tests/ on the path (common.*).
            env = minimal_env(home, **msst_env, PYTHONPATH=os.path.join(MSST, "tests"))
            cmd = [python, "-m", "pytest", "-q", "-p", "no:cacheprovider", "-c", os.devnull, "--rootdir", MSST,
                   "--continue-on-collection-errors",
                   "--import-mode=importlib", "-o", "python_files=*.py", f"--junitxml={xml}"] + msst_numbered_files()
        else:
            env = minimal_env(home, **msst_env)
            cmd = [python, "-m", "pytest", "tests", "-q", "-p", "no:cacheprovider", f"--junitxml={xml}"]
        t0 = time.time()
        try:
            proc = subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, text=True, timeout=timeout)
            tail = proc.stdout.strip().splitlines()[-1:] if proc.stdout else []
        except subprocess.TimeoutExpired:
            tail = [f"TIMEOUT after {timeout}s"]
        outcomes = _junit(xml) if os.path.exists(xml) else {}
        counts = {o: sum(1 for v in outcomes.values() if v == o) for o in OUTCOMES}
        seconds = round(time.time() - t0)
        suite_env = venv_freeze(python, home)
    summary = {"store": store, "suite": suite, "seconds": seconds, "counts": counts,
               "untrusted_pytest_tail": [untrusted(x) for x in tail], "outcomes": outcomes,
               **_provenance(state, store_version, suite_env)}
    json.dump(summary, open(xml[:-4] + ".json", "w"), indent=1)
    return summary


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stores", nargs="+", required=True, choices=sorted(STARTERS))
    ap.add_argument("--suites", nargs="+", default=["s3tests", "msst"], choices=["s3tests", "msst", "msst_numbered"])
    ap.add_argument("--s3tests-k", default="", help="optional name filter; default: the whole test_s3.py (838 tests)")
    ap.add_argument("--timeout", type=int, default=3600)
    ap.add_argument("--rerun-cascade", action="store_true",
                    help="re-run, in fresh sessions, the s3-tests tests of the latest run that never ran (see above)")
    args = ap.parse_args()
    if args.rerun_cascade:
        import glob
        for store in args.stores:
            # latest by the unix time in the file name, never by modification time (which changes on copy)
            runs = [f for f in sorted(glob.glob(os.path.join(RESULTS, "existing_suites", f"{store}-s3tests-*.json")),
                                      key=_stamp) if json.load(open(f))["store"] == store]
            runs = [f for f in runs if "outcomes_first_pass" not in json.load(open(f))]
            if not runs or not _cascaded(runs[-1][:-5] + ".xml"):
                print(f"{store}: nothing to re-run", flush=True)
                continue
            with running(STARTERS[store]) as st:
                s = rerun_cascade(store, st.endpoint, runs[-1], args.timeout, store_version=st.version)
            print(f"{store} s3tests after cascade re-run: {s['counts']} (first pass {s['counts_first_pass']}) "
                  f"{s['cascade_rerun']}", flush=True)
        return 0
    for store in args.stores:
        for suite in args.suites:
            with running(STARTERS[store]) as st:  # a fresh store per suite, so suites cannot affect each other
                s = run_suite(suite, store, st.endpoint, args.s3tests_k, args.timeout, store_version=st.version)
            print(f"{store} {st.version} {suite}: {s['counts']} in {s['seconds']}s {s['untrusted_pytest_tail']}",
                  flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
