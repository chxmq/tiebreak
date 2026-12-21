"""Vulnerability-window measurement: send request B a set time after request A and measure how often the guarantee
breaks, as a function of the gap between them.

Experiments
  cond_delete  two DeleteObject(If-Match=<same etag>) on a versioning-enabled bucket; violation = both succeed
  put_delete   PutObject (A) and DeleteObject (B) of the same key, versioning on; violation = A's acknowledged
               version is gone afterwards (see core/lost_version.py). A negative gap sends B first.

Method. Both requests are built and signed first and are then released at the HTTP layer, the later one after a
sleep (core/timing.py). The nominal gaps below were fixed before the runs and are only targets: the gap that was
really achieved is measured for every round at the socket and saved with the round's outcome, so the analysis bins
rounds by the measured gap. The nominal gaps are visited in random order within each pass over the list (seeded), so
a slow drift of the store during the run cannot masquerade as an effect of the gap. The clients are created once and
their connections opened before the first round. Uploads are sent without `Expect: 100-continue`. The latency of the
same requests without a competitor is recorded as a scale for the window. All times are client-side.

History: the first version of this experiment waited in a busy loop, which holds the Python interpreter lock and
delays the *other* thread's request, so two requests with a nominal gap of up to about 10 ms were in fact sent almost
together. Results from that version (results/timing_window/superseded/) overstate the window and must not be used.

Usage: python -m tiebreak.experiments.timing_window --store seaweedfs --experiment cond_delete
"""

from __future__ import annotations

import argparse
import random
import time
import uuid

from ..core.delete_race import _del
from ..core.lost_version import CHECKED, LostVersionProbe
from ..core.paths import ResultFile, env_info
from ..core.race import make_bucket, make_client
from ..core.stores import STARTERS, running
from ..core.timing import summary, timed_pair

_POS = [0.1, 0.2, 0.3, 0.4, 0.5, 0.75, 1, 1.5, 2, 3, 5, 10, 20, 50]
GAPS_MS = {
    "cond_delete": [0] + _POS,                                  # the two requests are identical: |gap| is what matters
    "put_delete": [-g for g in reversed(_POS)] + [0] + _POS,    # negative: the delete is sent first
}
DEFINITE = ("ok", "412", "404", "409")


class CondDelete:
    """Two conditional deletes of the same object. Violation: both are answered with success."""

    def __init__(self, ep, bucket: str):
        self.bucket = bucket
        self.a, self.b, self.s = make_client(ep), make_client(ep), make_client(ep)
        for c in (self.a, self.b, self.s):
            c.head_bucket(Bucket=bucket)

    def round(self, gap_ms: float) -> dict:
        k = f"win-{uuid.uuid4().hex[:10]}"
        try:
            etag = self.s.put_object(Bucket=self.bucket, Key=k, Body=b"x")["ETag"]
        except Exception as exc:  # noqa: BLE001
            return {"v": None, "a": "setup_failed", "b": type(exc).__name__, "gap": None, "err": None}
        ra, rb, t = timed_pair(self.a, self.b, lambda: _del(self.a, self.bucket, k, etag),
                               lambda: _del(self.b, self.bucket, k, etag), gap_ms)
        both = ra == "ok" and rb == "ok"
        # a round with an answer that does not say what the store decided (5xx, timeout) is not evaluated,
        # unless the violation is visible anyway
        v = 1 if both else (0 if ra in DEFINITE and rb in DEFINITE else None)
        return {"v": v, "a": ra, "b": rb, "gap": t["gap_ms"], "err": t["gap_err_ms"],
                "lat_a": t["latency_a_ms"], "lat_b": t["latency_b_ms"]}

    def baseline(self, n: int) -> dict:
        lat = []
        for _ in range(n):
            k = f"base-{uuid.uuid4().hex[:10]}"
            etag = self.s.put_object(Bucket=self.bucket, Key=k, Body=b"x")["ETag"]
            lat.append(_solo(self.a, lambda: self.a.delete_object(Bucket=self.bucket, Key=k, IfMatch=etag)))
        return {"conditional_delete": summary(lat)}


class PutDelete:
    """An upload racing a delete. Violation: the upload's acknowledged version is gone (or holds other bytes)."""

    def __init__(self, ep, bucket: str):
        self.bucket = bucket
        self.probe = LostVersionProbe(ep, bucket)

    def round(self, gap_ms: float) -> dict:
        r = self.probe.round(gap_ms)
        o = r["outcome"]
        v = (1 if o in ("lost", "wrong_bytes") else 0) if o in CHECKED else None
        return {"v": v, "a": r["put"], "b": r["delete"], "outcome": o, "gap": r["gap_ms"], "err": r["gap_err_ms"],
                "lat_a": r["latency_put_ms"], "lat_b": r["latency_delete_ms"]}

    def baseline(self, n: int) -> dict:
        p, put, dele = self.probe, [], []
        for _ in range(n):
            k = f"base-{uuid.uuid4().hex[:10]}"
            p.s.put_object(Bucket=self.bucket, Key=k, Body=b"v0")
            put.append(_solo(p.a, lambda: p.a.put_object(Bucket=self.bucket, Key=k, Body=uuid.uuid4().bytes)))
            dele.append(_solo(p.b, lambda: p.b.delete_object(Bucket=self.bucket, Key=k)))
        return {"put": summary(put), "delete": summary(dele)}


def _solo(client, fn) -> float | None:
    """Latency of one request alone, measured like the racing ones: from its last socket write to the return."""
    st = client._ib
    st.clear()
    fn()
    done = time.perf_counter_ns()
    return None if st.sent_ns is None else (done - st.sent_ns) / 1e6


def point(gap: float, rows: list[dict]) -> dict:
    ev = [r for r in rows if r["v"] is not None]
    outcomes: dict[str, int] = {}
    for r in rows:
        key = r.get("outcome") or f"{r['a']}/{r['b']}"
        outcomes[key] = outcomes.get(key, 0) + 1
    return {"gap_ms": gap, "rounds": len(rows), "evaluated": len(ev), "violations": sum(r["v"] for r in ev),
            "outcomes": dict(sorted(outcomes.items())),
            "realised_gap_ms": summary([r["gap"] for r in rows]),
            "gap_uncertainty_ms": summary([r["err"] for r in rows]),
            "latency_first_ms": summary([r.get("lat_a") for r in rows]),
            "latency_second_ms": summary([r.get("lat_b") for r in rows])}


EXPERIMENTS = {"cond_delete": CondDelete, "put_delete": PutDelete}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--store", required=True, choices=sorted(STARTERS), metavar="STORE")
    ap.add_argument("--experiment", required=True, choices=sorted(EXPERIMENTS))
    ap.add_argument("--rounds", type=int, default=100, help="rounds per nominal gap (default 100)")
    ap.add_argument("--versioning", default="enabled", choices=["off", "enabled", "suspended"])
    ap.add_argument("--seed", type=int, default=0, help="seed of the order in which the gaps are visited")
    args = ap.parse_args()
    gaps = GAPS_MS[args.experiment]
    out = {"store": args.store, "experiment": args.experiment, "rounds": args.rounds, "versioning": args.versioning,
           "platform": env_info(), "seed": args.seed, "nominal_gaps_ms": gaps, "expect_100_continue": False,
           "per_round_fields": {"n": "nominal gap (ms)", "gap": "measured gap, send(B) - send(A) (ms)",
                                "err": "uncertainty of the measured gap (ms)", "v": "1 violation, 0 none, null not evaluated",
                                "a": "answer to A", "b": "answer to B"},
           "points": [], "per_round": []}
    with ResultFile("timing_window", f"window-{args.store}-{args.experiment}", out) as rf, \
            running(STARTERS[args.store]) as st:
        out.update(version=st.version, build=st.build)
        bucket = f"ism-validation-win-{args.experiment.replace('_', '-')}"
        out["versioning_actual"] = make_bucket(st.endpoint, bucket, args.versioning)
        if args.experiment == "put_delete" and out["versioning_actual"] != "Enabled":
            raise SystemExit(f"{args.store} did not enable versioning ({out['versioning_actual']}): "
                             "the upload-versus-delete experiment needs versions")
        exp = EXPERIMENTS[args.experiment](st.endpoint, bucket)
        out["baseline_latency_ms"] = exp.baseline(50)
        rng = random.Random(args.seed)
        rows: dict[float, list[dict]] = {g: [] for g in gaps}
        for i in range(args.rounds):
            for g in rng.sample(gaps, len(gaps)):  # every gap once per pass, in a fresh random order
                r = exp.round(g)
                rows[g].append(r)
                out["per_round"].append({"n": g, **{k: (round(x, 4) if isinstance(x, float) else x)
                                                   for k, x in r.items() if k not in ("lat_a", "lat_b")}})
            if (i + 1) % 10 == 0 or i + 1 == args.rounds:
                out["points"] = [point(g, rows[g]) for g in gaps]
                rf.save()
        for p in out["points"]:
            real = p["realised_gap_ms"]["median"] if p["realised_gap_ms"] else float("nan")
            print(f"{args.store} {args.experiment} gap {p['gap_ms']:+6.2f} ms (measured median {real:+7.3f}): "
                  f"{p['violations']:3d}/{p['evaluated']} " + "#" * round(20 * p["violations"] / max(1, p["evaluated"])),
                  flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
