"""Replication with statistics: repeated independent trials, each on a freshly started store.

    python -m tiebreak.experiments.replication --store seaweedfs --experiment cond_delete --trials 5 --rounds 50

Experiments (all on a versioning-enabled bucket):
  cond_delete       N clients send DeleteObject(If-Match=<same etag>); event = 2+ successes   (SeaweedFS #12619)
  lost_version      PUT races DELETE; event = acknowledged VersionId answers "no such version" (Versity #2200)
  multipart_create  N clients complete multipart uploads with If-None-Match:*; event = 2+ winners (SeaweedFS #12208)

Statistics. Rounds within one trial share a store instance and are not independent of each other, and rates vary
between trials more than a binomial model allows. The interval to report (ci95) is therefore taken over trials: the
mean of the per-trial rates with a t interval. Two cases need another interval, because a t interval then collapses
or undercovers: when the trials do not differ at all (for example no event in any trial), and when events are rare
(fewer than ten events, or fewer than ten non-events, in total). There the pooled count is used with a Wilson
interval on the effective sample size, i.e. the number of rounds divided by the design effect (observed
between-trial variance over binomial variance) when that is above one. ci_method says which interval was used.
Rates are per EVALUATED round: rounds whose setup failed or in which a request failed for an unrelated reason are
left out and counted. The result file is rewritten after every trial, and the platform is recorded with it.
"""

from __future__ import annotations

import argparse
import faulthandler
import math
import uuid

from ..core.delete_race import concurrent
from ..core.lost_version import LostVersionProbe
from ..core.paths import ResultFile, env_info
from ..core.race import make_bucket, multipart_create_race
from ..core.stores import STARTERS, running
from ..core.timing import summary

# two-sided 95% quantiles of Student's t for 1 to 30 degrees of freedom
T_975 = [12.706, 4.303, 3.182, 2.776, 2.571, 2.447, 2.365, 2.306, 2.262, 2.228, 2.201, 2.179, 2.160, 2.145, 2.131,
         2.120, 2.110, 2.101, 2.093, 2.086, 2.080, 2.074, 2.069, 2.064, 2.060, 2.056, 2.052, 2.048, 2.045, 2.042]


def wilson(k: float, n: float, z: float = 1.96) -> tuple[float, float]:
    """Wilson score interval for k events in n rounds (k and n may be fractional: effective sample sizes)."""
    if n <= 0:
        return (0.0, 1.0)
    p = k / n
    d = 1 + z * z / n
    centre = (p + z * z / (2 * n)) / d
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return (max(0.0, centre - half), min(1.0, centre + half))


def trial_stats(events: list[int], n: int | list[int]) -> dict:
    """Rate over trials. events[i] is the number of events among the n[i] evaluated rounds of trial i (one n for all
    trials is also accepted). Trials without an evaluated round are left out."""
    ns = [n] * len(events) if isinstance(n, int) else list(n)
    pairs = [(e, m) for e, m in zip(events, ns) if m > 0]
    k = len(pairs)
    total_e, total_n = sum(e for e, _ in pairs), sum(m for _, m in pairs)
    if k == 0:
        return {"trials_used": 0, "mean_rate": None, "pooled_rate": None, "ci95": None, "ci_method": "no evaluated round",
                "t95": None, "wilson95": None, "design_effect": None, "min_rate": None, "max_rate": None}
    rates = [e / m for e, m in pairs]
    mean, pooled = sum(rates) / k, total_e / total_n
    same = all(e * pairs[0][1] == pairs[0][0] * m for e, m in pairs)  # identical rates, exact on the counts
    var = (0.0 if same else sum((r - mean) ** 2 for r in rates) / (k - 1)) if k > 1 else None  # float sums leave ~1e-34
    binom = pooled * (1 - pooled) / (total_n / k)  # variance of one trial's rate if rounds were independent
    design = (var / binom) if (var is not None and binom > 0) else None
    t95 = None
    if var is not None:
        half = (T_975[k - 2] if k - 1 <= len(T_975) else 1.96) * math.sqrt(var / k)
        t95 = [max(0.0, mean - half), min(1.0, mean + half)]
    n_eff = total_n / max(1.0, design or 1.0)
    w = wilson(pooled * n_eff, n_eff)
    rare = min(total_e, total_n - total_e) < 10
    if var is None:
        ci, method = list(w), "Wilson, pooled rounds (one trial)"
    elif var == 0:
        ci, method = list(w), "Wilson, pooled rounds (the trials do not differ)"
    elif rare:
        ci, method = list(w), "Wilson, effective sample size (fewer than ten events or non-events)"
    else:
        ci, method = t95, f"t interval over {k} trials"
    return {"trials_used": k, "mean_rate": mean, "pooled_rate": pooled, "ci95": ci, "ci_method": method,
            "t95": t95, "wilson95": list(wilson(total_e, total_n)), "design_effect": design,
            "min_rate": min(rates), "max_rate": max(rates)}


def one_trial(store: str, experiment: str, rounds: int, writers: int) -> dict:
    """One trial on a fresh store. Returns {events, evaluated, version, build, detail}."""
    # watchdog: if a trial stalls, print every thread's stack to stderr
    faulthandler.dump_traceback_later(900, repeat=True)
    try:
        return _trial(store, experiment, rounds, writers)
    finally:
        faulthandler.cancel_dump_traceback_later()


def _trial(store: str, experiment: str, rounds: int, writers: int) -> dict:
    with running(STARTERS[store]) as st:
        bucket = f"ism-validation-rep-{uuid.uuid4().hex[:6]}"
        actual = make_bucket(st.endpoint, bucket, "enabled")
        base = {"version": st.version, "build": st.build}
        if experiment == "cond_delete":
            r = concurrent(st.endpoint, bucket, rounds, writers)
            r["versioning"] = actual
            return {**base, "events": r["rounds_with_multiple_successful_deletes"], "evaluated": r["rounds_evaluated"],
                    "detail": r}
        if experiment == "lost_version":
            r = LostVersionProbe(st.endpoint, bucket).run(rounds)
            r["versioning"] = actual
            # wrong_bytes (the version answers with other bytes) is a violation too; it is reported in the detail
            return {**base, "events": r["lost"], "evaluated": r["checked"], "detail": r}
        if experiment == "multipart_create":
            res = multipart_create_race(st.endpoint, bucket, rounds, writers)
            hist: dict[int, int] = {}
            for x in res:
                hist[x.n_wins] = hist.get(x.n_wins, 0) + 1
            errors = sum(x.n_wins < 2 and any(o.startswith("error") for o in x.outcomes) for x in res)
            return {**base, "events": sum(x.n_wins >= 2 for x in res), "evaluated": rounds - errors,
                    "detail": {"versioning": actual, "winners_per_round": hist, "rounds_with_error": errors,
                               "send_spread_ms": summary([x.spread_ms for x in res]),
                               "rounds_with_a_late_send": sum(x.late_sends > 0 for x in res)}}
        raise ValueError(experiment)


def cell_summary(writers: int, rounds: int, trials: list[dict]) -> dict:
    ok = [t for t in trials if "error" not in t]
    events, evaluated = [t["events"] for t in ok], [t["evaluated"] for t in ok]
    return {"writers": writers, "rounds_per_trial": rounds, "trials": len(trials),
            "trials_failed": len(trials) - len(ok),
            "per_trial": events, "per_trial_evaluated": evaluated,
            "events": sum(events), "rounds": sum(evaluated), "rounds_attempted": rounds * len(ok),
            "rate": (sum(events) / sum(evaluated)) if sum(evaluated) else None,
            **trial_stats(events, evaluated),
            "versions": sorted({t["version"] for t in ok}), "builds": [t["build"] for t in ok][:1],
            "per_trial_detail": [t.get("detail") or {"error": t["error"]} for t in trials]}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--store", required=True, choices=sorted(STARTERS), metavar="STORE")
    ap.add_argument("--experiment", required=True, choices=["cond_delete", "lost_version", "multipart_create"])
    ap.add_argument("--trials", type=int, default=5, help="independent trials, each on a fresh store (default 5)")
    ap.add_argument("--rounds", type=int, default=50, help="rounds per trial (default 50)")
    ap.add_argument("--writers", type=int, nargs="+", default=[2], help="concurrent clients; several values allowed")
    args = ap.parse_args()
    env = env_info()
    out = {"store": args.store, "experiment": args.experiment, "platform": env, "cells": []}
    code = 0
    with ResultFile("replication", f"{args.experiment}-{args.store}-{env['os'].lower()}", out) as rf:
        for w in args.writers:
            trials: list[dict] = []
            out["cells"].append({})
            for _ in range(args.trials):
                try:
                    trials.append(one_trial(args.store, args.experiment, args.rounds, w))
                except Exception as exc:  # noqa: BLE001  (a failed trial is recorded; the others still count)
                    trials.append({"error": f"{type(exc).__name__}: {str(exc)[:200]}"})
                    code = 2
                cell = out["cells"][-1] = cell_summary(w, args.rounds, trials)
                if cell["versions"]:
                    out["version"] = cell["versions"][0]
                rf.save()
            ci = cell["ci95"]
            de = "n/a" if cell["design_effect"] is None else f"{cell['design_effect']:.1f}"
            rate = "n/a" if cell["rate"] is None else f"{cell['rate']:.1%}"
            print(f"{env['os']:6s} {args.store} {args.experiment} writers={w}: {cell['events']}/{cell['rounds']} = {rate} "
                  + (f"[95% CI {ci[0]:.1%}-{ci[1]:.1%}, {cell['ci_method']}; " if ci else "[no interval; ")
                  + f"design effect {de}] per trial {cell['per_trial']} of {cell['per_trial_evaluated']} evaluated"
                  + (f"; {cell['trials_failed']} trials failed" if cell["trials_failed"] else ""), flush=True)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
