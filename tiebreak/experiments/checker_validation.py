"""Validation of the linearizability checker and the recording harness. Needs no store.

    python -m tiebreak.experiments.checker_validation [--histories 20000] [--rounds 20]

1. Search against a brute-force oracle on random histories of up to six operations, under both models.
2. Controls with the toy server (core/toy_s3.py): a correct server must give no flagged round, and a server with a
   check-then-write race must be flagged, for every workload and both write paths.
"""

import argparse
import random
import time

from ..core.bruteforce import brute_force, random_history
from ..core.histories import run_histories
from ..core.linearizability import check
from ..core.paths import ResultFile, env_info
from ..core.race import Endpoint, ensure_bucket
from ..core.toy_s3 import ToyS3

CELLS = [("create", "single"), ("create", "multipart"), ("cas", "single"), ("cas", "multipart"), ("mixed", "single"),
         ("mixed", "multipart"), ("cdelete", "single"), ("churn", "single"), ("churn-nocd", "single")]


def fuzz(n: int, seed: int) -> dict:
    out = {}
    for lenient in (False, True):
        rng = random.Random(seed)
        nonlin = disagree = 0
        sizes: dict[int, int] = {}
        first = None
        for _ in range(n):
            ops = random_history(rng)
            sizes[len(ops)] = sizes.get(len(ops), 0) + 1
            got = check(ops, lenient=lenient).linearizable
            want = brute_force(ops, lenient)
            nonlin += not want
            if got != want:
                disagree += 1
                first = first or [vars(o) for o in ops]
        out["lenient" if lenient else "strict"] = {
            "histories": n, "non_linearizable": nonlin, "disagreements": disagree, "seed": seed,
            "histories_by_length": dict(sorted(sizes.items())), "first_disagreement": first}
    return out


def toy_controls(rounds: int) -> dict:
    out = {}
    for mode in ("correct", "racy"):
        with ToyS3(mode, race_window_s=0.01) as s:
            ep = Endpoint(f"toy-{mode}", s.endpoint)
            ensure_bucket(ep, "controls")
            cells = []
            for wl, via in CELLS:
                r = run_histories(ep, "controls", wl, via, rounds, writers=4, keep_histories=False)
                cells.append({k: r[k] for k in ("workload", "via", "rounds", "non_linearizable_rounds",
                                                "non_linearizable_rounds_lenient", "inconclusive_rounds",
                                                "no_contention_rounds", "unknown_outcome_ops")})
            out[mode] = {"cells": cells, "rounds": sum(c["rounds"] for c in cells),
                         "flagged_strict": sum(c["non_linearizable_rounds"] for c in cells),
                         "flagged_lenient": sum(c["non_linearizable_rounds_lenient"] for c in cells)}
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--histories", type=int, default=20000)
    ap.add_argument("--rounds", type=int, default=20)
    ap.add_argument("--seed", type=int, default=20261124)
    args = ap.parse_args()
    t0 = time.time()
    out: dict = {"platform": env_info()}
    with ResultFile("checker_validation", "checker-validation", out) as rf:
        out["brute_force"] = fuzz(args.histories, args.seed)
        for mode, r in out["brute_force"].items():
            print(f"brute force, {mode}: {r['histories']} histories, {r['non_linearizable']} non-linearizable, "
                  f"{r['disagreements']} disagreements", flush=True)
        rf.save()
        out["toy_controls"] = toy_controls(args.rounds)
        for mode, r in out["toy_controls"].items():
            print(f"toy server, {mode}: flagged {r['flagged_strict']}/{r['rounds']} rounds (strict), "
                  f"{r['flagged_lenient']}/{r['rounds']} (lenient)", flush=True)
        out["seconds"] = round(time.time() - t0, 1)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
