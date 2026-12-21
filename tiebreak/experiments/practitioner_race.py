"""A practitioner baseline: Versity Gateway's own conditional-write race test, run unmodified against each store.

    python -m tiebreak.experiments.practitioner_race --stores minio seaweedfs

The test (tests/conditionalrace/conditional_race_test.go in versitygw v1.11.0, Apache-2.0) replicates the start-up
probe of Block's buzz: a sequential round trip, then 32 concurrent PutObject requests with If-Match and 32 with
If-None-Match: *, three rounds each, expecting exactly one success and 31 answers of 412. It is written in Go, so
its 32 writers are truly parallel. It reads its endpoint from the environment, which lets it run against any store.
It covers conditional PutObject only: no multipart completion, copy or delete, and no versioned-bucket semantics.
We run it twice per store: on a bucket it creates itself (unversioned) and on a bucket we create with versioning
enabled beforehand. The Go modules must already be in the local module cache (GOPROXY=off: nothing is downloaded).

The test is third-party code: it runs with a minimal environment (existing_suites.minimal_env, HOME in a fresh
temporary directory) and its output is stored only under keys whose names start with 'untrusted_'.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import tempfile
import uuid

from ..core.paths import BUILD, env_info, result_file
from ..core.race import make_bucket
from ..core.stores import STARTERS, running
from .existing_suites import git_state, minimal_env, untrusted

SRC = os.path.join(BUILD, "third_party", "versitygw-v1.11.0")
TESTS = "TestLiveSequentialRoundTrip|TestLiveIfMatchRace|TestLiveIfNoneMatchRace"


def go_env() -> dict[str, str]:
    """GOPATH, GOMODCACHE and GOCACHE as the Go tool resolves them in our own environment. Their defaults live under
    HOME, and the test runs with HOME set to a scratch directory and GOPROXY=off, so they are passed explicitly: the
    module cache must stay reachable offline."""
    try:
        p = subprocess.run(["go", "env", "-json", "GOPATH", "GOMODCACHE", "GOCACHE"], capture_output=True, text=True,
                           timeout=60)
        values = json.loads(p.stdout or "{}")
    except (OSError, ValueError, subprocess.TimeoutExpired):
        return {}
    return {k: v for k, v in values.items() if k in ("GOPATH", "GOMODCACHE", "GOCACHE") and v}


def run_test(ep, bucket: str, timeout: int = 300) -> dict:
    cmd = ["go", "test", "-count=1", "-json", "-run", TESTS, "./tests/conditionalrace/"]
    with tempfile.TemporaryDirectory(prefix="ism-practitioner-home-", ignore_cleanup_errors=True) as home:
        env = minimal_env(home, **go_env(), VERSITY_ENDPOINT=ep.url, VERSITY_ACCESS_KEY=ep.access_key,
                          VERSITY_SECRET_KEY=ep.secret_key, VERSITY_BUCKET=bucket, GOFLAGS="-mod=mod", GOPROXY="off")
        try:
            p = subprocess.run(cmd, cwd=SRC, env=env, capture_output=True, text=True, timeout=timeout)
        except subprocess.TimeoutExpired:
            return {"error": f"timeout after {timeout} s"}
    tests: dict[str, dict] = {}
    for line in p.stdout.splitlines():
        try:
            ev = json.loads(line)
        except ValueError:
            continue
        name = ev.get("Test")
        if not name:
            continue
        t = tests.setdefault(name, {"result": None, "untrusted_output": []})
        if ev.get("Action") in ("pass", "fail", "skip"):
            t["result"] = ev["Action"]
        elif ev.get("Action") == "output" and ("---" not in ev.get("Output", "") and "===" not in ev.get("Output", "")):
            t["untrusted_output"].append(untrusted(ev["Output"].strip()))
    for t in tests.values():
        t["untrusted_output"] = [x for x in t["untrusted_output"] if x][:8]
    return {"tests": tests, "exit_code": p.returncode,
            "untrusted_stderr_tail": [untrusted(x) for x in p.stderr.strip().splitlines()[-3:]]}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stores", nargs="+", required=True, choices=sorted(STARTERS))
    args = ap.parse_args()
    state = git_state(SRC)  # suite_commit, suite_dirty, suite_status
    try:
        go_version = subprocess.run(["go", "version"], capture_output=True, text=True, timeout=60).stdout.strip()
    except (OSError, subprocess.TimeoutExpired):
        go_version = ""
    out = {"platform": env_info(), "test_source": f"versitygw {state['suite_commit']} tests/conditionalrace",
           **state, "go_version": go_version, "stores": {}}
    for name in args.stores:
        with running(STARTERS[name]) as st:
            # 'version' is kept for readers of earlier files; 'store_version' is the name used by every runner
            res = {"version": st.version, "store_version": untrusted(st.version), "buckets": {}}
            for mode in ("off", "enabled"):
                bucket = f"ism-validation-vrace-{mode}-{uuid.uuid4().hex[:6]}"
                actual = make_bucket(st.endpoint, bucket, mode) if mode == "enabled" else "created by the test"
                r = run_test(st.endpoint, bucket)
                r["versioning"] = actual
                res["buckets"][mode] = r
                summary = {k: v["result"] for k, v in r.get("tests", {}).items()} or r.get("error")
                print(f"{name} {st.version} bucket versioning={mode} ({actual}): {summary}", flush=True)
            out["stores"][name] = res
    path = result_file("practitioner_race", "versity-race-test")
    json.dump(out, open(path, "w"), indent=1)
    print("saved:", path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
