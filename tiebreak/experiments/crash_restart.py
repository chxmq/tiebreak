"""E7 runner: crash-restart trials per store.

Usage: python -m tiebreak.experiments.crash_restart --stores toy-durable toy-lossy minio --trials 20

toy-durable and toy-lossy are the controls: the first must never be flagged, the second (which acknowledges writes
before they reach the disk) must be. The result file is rewritten after every trial, and every key's history is
saved next to it (<name>.histories.jsonl.gz) so that verdicts can be re-checked. Stores that run in a container
are not offered: a signal to the docker client does not stop the container.
"""

import argparse

from ..core.crash import trial
from ..core.paths import ResultFile, append_histories, env_info
from ..core.race import ensure_bucket
from ..core.stores import CONTAINER_STORES, STARTERS, StoreUnavailable, running
from ..core.timing import summary


def totals(trials: list[dict]) -> dict:
    clean = [t for t in trials if "inconclusive" not in t and "error" not in t]
    add = lambda rows, k: sum(t.get(k, 0) for t in rows)  # noqa: E731
    dist = lambda k: summary([t.get(k) for t in clean])  # noqa: E731
    return {"trials_run": len(trials), "trials_conclusive": len(clean),
            "trials_inconclusive": sum("inconclusive" in t for t in trials),
            "trials_failed": sum("error" in t for t in trials),
            # keys of conclusive trials only: an inconclusive trial cannot vouch for its keys
            "keys_total": add(clean, "keys"),
            "non_linearizable_keys": add(clean, "non_linearizable_keys"),
            "non_linearizable_keys_lenient": add(clean, "non_linearizable_keys_lenient"),
            "non_linearizable_keys_in_inconclusive_trials":
                add([t for t in trials if "inconclusive" in t], "non_linearizable_keys"),
            "trials_with_a_flagged_key": sum(t.get("non_linearizable_keys", 0) > 0 for t in clean),
            "acked_writes": add(clean, "acked_writes"), "unknown_ops": add(clean, "unknown_ops"),
            "writes_in_flight_at_kill": add(clean, "writes_in_flight_at_kill"),
            "trials_with_a_write_in_flight_at_kill": sum(t.get("writes_in_flight_at_kill", 0) > 0 for t in clean),
            "writes_acked_within_500ms_before_kill": add(clean, "writes_acked_within_500ms_before_kill"),
            # observed kill timing (ms from the chosen write's socket writes to the kill signal), not an assumed bound
            "trigger_to_kill_ms": dist("trigger_to_kill_ms"),
            "chosen_write_send_to_kill_ms": dist("chosen_write_send_to_kill_ms"),
            "chosen_write_first_write_to_kill_ms": dist("chosen_write_first_write_to_kill_ms"),
            "chosen_writes_answered_before_kill": sum(t.get("chosen_write_answered_before_kill") is True
                                                      for t in clean)}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--stores", nargs="+", required=True, metavar="STORE",
                    choices=sorted(s for s in STARTERS if s not in CONTAINER_STORES))
    ap.add_argument("--trials", type=int, default=20)
    ap.add_argument("--seed", type=int, default=1000, help="trial i uses seed + i (kill point and pacing)")
    ap.add_argument("--tag", default="", help="added to the result file name")
    args = ap.parse_args()
    out: dict = {}
    code = 0
    with ResultFile("crash_restart", f"crash-{args.tag}" if args.tag else "crash", out) as rf:
        for name in args.stores:
            res = out[name] = {"store": name, "status": "running", "platform": env_info(), "trials": []}
            try:
                with running(STARTERS[name]) as st:
                    res.update(version=st.version, build=st.build)
                    bucket = f"ism-validation-crash-{name.replace('.', '-')}"[:63]
                    ensure_bucket(st.endpoint, bucket)
                    for i in range(args.trials):
                        try:
                            r = trial(st, bucket, seed=args.seed + i)
                        except StoreUnavailable:
                            raise
                        except Exception as exc:  # noqa: BLE001  (one trial fails; later trials still run)
                            r = {"keys": 0, "seed": args.seed + i, "error": f"{type(exc).__name__}: {str(exc)[:200]}"}
                        append_histories(rf.path, [{"store": name, "trial": i, **h} for h in r.pop("histories", [])])
                        res["trials"].append(r)
                        res.update(totals(res["trials"]))
                        rf.save()
                        print(name, i, {k: v for k, v in r.items() if k not in ("examples", "result_codes")}, flush=True)
                res["status"] = "complete"
            except StoreUnavailable as exc:
                res.update(status="store unavailable", error=str(exc)[:300])
                code = max(code, 3)
            except Exception as exc:  # noqa: BLE001
                res.update(status="failed", error=f"{type(exc).__name__}: {str(exc)[:300]}")
                code = max(code, 2)
            res.update(totals(res["trials"]))
            rf.save()
            print(f"== {name}: non-linearizable keys {res['non_linearizable_keys']}/{res['keys_total']} in "
                  f"{res['trials_conclusive']} conclusive trials ({res['trials_inconclusive']} inconclusive, "
                  f"{res['trials_failed']} failed); writes in flight at the kill: {res['writes_in_flight_at_kill']}"
                  + (f"; status {res['status']}: {res.get('error')}" if res["status"] != "complete" else ""), flush=True)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
