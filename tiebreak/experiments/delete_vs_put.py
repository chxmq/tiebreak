"""Conditional delete racing an unconditional upload of the same key (the race of SeaweedFS issue #14025).

    python -m tiebreak.experiments.delete_vs_put --stores seaweedfs seaweedfs-4.54 seaweedfs-4.59 minio

Each round: PUT v1 (ETag e1); then client A sends a plain PutObject of v2 while client B sends DeleteObject with
If-Match: e1, `gap` ms after A (negative: before). If the two were atomic, either order is fine: delete first gives
204 and v2 lands on top; upload first makes the delete fail its condition (412). Either way the key reads back as v2.
A round in which both succeed and the key does not read back as v2 is a violation: the delete was evaluated against
v1 but applied after v2 (versioned: a delete marker hides v2; suspended: v2's null version is replaced).
Before each cell's races a single-client control checks the condition at all: PUT v1, PUT v2, DeleteObject with
If-Match of v1 must be refused and the key must still read v2, and a delete with the current ETag must succeed. A
store that ignores If-Match on deletes fails it and "violates" in every mode; its race counts are kept but labelled.
The history checker's churn workload mixes these operations, but a round there rarely overlaps exactly this pair.
"""

from __future__ import annotations

import argparse
import random
import uuid
from collections import Counter

from ..core.paths import ResultFile, env_info
from ..core.race import classify, make_bucket, make_client
from ..core.stores import STARTERS, StoreUnavailable, running
from ..core.timing import summary, timed_pair
from . import object_lock_races  # noqa: F401  registers the builds added after the core was frozen

GAPS = (-1.0, -0.5, 0.0, 0.5, 1.0, 2.0)


def _call(fn):
    try:
        return "ok", fn()
    except Exception as exc:  # noqa: BLE001
        return classify(exc), None


def race_round(a, b, c, bucket: str, gap: float) -> dict:
    key = uuid.uuid4().hex
    e1 = c.put_object(Bucket=bucket, Key=key, Body=b"v1")["ETag"]
    v2 = ("v2-" + uuid.uuid4().hex).encode()
    (pu, _), (de, _), t = timed_pair(a, b, lambda: _call(lambda: a.put_object(Bucket=bucket, Key=key, Body=v2)),
                                     lambda: _call(lambda: b.delete_object(Bucket=bucket, Key=key, IfMatch=e1)), gap)
    st, body = _call(lambda: c.get_object(Bucket=bucket, Key=key)["Body"].read())
    after = "v2" if body == v2 else "v1" if body == b"v1" else st if st != "ok" else "other"
    return {"gap_nominal_ms": gap, "gap_ms": t["gap_ms"], "gap_err_ms": t["gap_err_ms"], "put": pu, "delete": de,
            "after": after, "violation": pu == "ok" and de == "ok" and after != "v2"}


CONTROL_FAILED = "control failed: store ignores the condition"


def sequential(c, bucket: str) -> dict:
    """One client, one request at a time: a delete conditional on a stale ETag must be refused and leave v2 in place;
    a delete conditional on the current ETag must succeed."""
    key = uuid.uuid4().hex
    e1 = c.put_object(Bucket=bucket, Key=key, Body=b"v1")["ETag"]
    c.put_object(Bucket=bucket, Key=key, Body=b"v2")
    stale = _call(lambda: c.delete_object(Bucket=bucket, Key=key, IfMatch=e1))[0]
    st, body = _call(lambda: c.get_object(Bucket=bucket, Key=key)["Body"].read())
    after = "v2" if body == b"v2" else st if st != "ok" else "other"
    key2 = uuid.uuid4().hex
    e = c.put_object(Bucket=bucket, Key=key2, Body=b"v")["ETag"]
    current = _call(lambda: c.delete_object(Bucket=bucket, Key=key2, IfMatch=e))[0]
    return {"stale_delete": stale, "after_stale_delete": after, "current_delete": current,
            "correct": stale != "ok" and after == "v2" and current == "ok"}


def summarize(rows: list[dict], control: dict | None = None) -> dict:
    return {**({"label": CONTROL_FAILED} if control and control["correct"] is False else {}), "rounds": len(rows), "both_ok": sum(r["put"] == "ok" and r["delete"] == "ok" for r in rows),
            "violations": sum(r["violation"] for r in rows),
            "outcomes": dict(sorted(Counter(f"{r['put']}/{r['delete']}/{r['after']}" for r in rows).items())),
            "realised_gap_ms": summary([r["gap_ms"] for r in rows])}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--stores", nargs="+", required=True, choices=sorted(STARTERS), metavar="STORE")
    ap.add_argument("--rounds", type=int, default=50, help="rounds per nominal gap and versioning mode")
    ap.add_argument("--versioning", nargs="+", default=["off", "enabled", "suspended"],
                    choices=["off", "enabled", "suspended"])
    ap.add_argument("--seed", type=int, default=14025)
    ap.add_argument("--tag", default="")
    args = ap.parse_args()
    rng = random.Random(args.seed)
    out: dict = {"seed": args.seed}
    code = 0
    with ResultFile("delete_vs_put", "delete-vs-put" + (f"-{args.tag}" if args.tag else ""), out) as rf:
        for name in args.stores:
            res = out[name] = {"store": name, "status": "running", "platform": env_info(), "cells": {}}
            try:
                with running(STARTERS[name]) as st:
                    res.update(version=st.version, build=st.build)
                    a, b, c = (make_client(st.endpoint, expect_continue=False), make_client(st.endpoint),
                               make_client(st.endpoint))
                    for v in args.versioning:
                        bucket = f"ism-dvp-{v}-{uuid.uuid4().hex[:6]}"
                        make_bucket(st.endpoint, bucket, v)
                        for cl in (a, b, c):
                            cl.head_bucket(Bucket=bucket)
                        try:
                            seq = sequential(c, bucket)
                        except Exception as exc:  # noqa: BLE001
                            seq = {"correct": None, "error": f"{type(exc).__name__}: {str(exc)[:160]}"}
                        plan = [g for g in GAPS for _ in range(args.rounds)]
                        rng.shuffle(plan)
                        rows = [race_round(a, b, c, bucket, g) for g in plan]
                        res["cells"][v] = {"sequential": seq, "summary": summarize(rows, seq),
                                           "by_gap": {str(g): summarize([r for r in rows if r["gap_nominal_ms"] == g])
                                                      for g in GAPS},
                                           "rounds": rows}
                        rf.save()
                        s = res["cells"][v]["summary"]
                        ctl = {True: "ok", False: "FAILED", None: "error"}[seq["correct"]]
                        print(f"{name} {st.version} {v}: control {ctl}, both ok {s['both_ok']}/{s['rounds']}, violations "
                              f"{s['violations']}", flush=True)
                res["status"] = "complete"
            except StoreUnavailable as exc:
                res.update(status="store unavailable", error=str(exc)[:300])
                code = max(code, 3)
            except Exception as exc:  # noqa: BLE001
                res.update(status="failed", error=f"{type(exc).__name__}: {str(exc)[:300]}")
                code = max(code, 2)
            rf.save()
    return code


if __name__ == "__main__":
    raise SystemExit(main())
