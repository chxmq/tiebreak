"""Object Lock model-based search per store; finds distinct, shrunk violation classes.

Usage: python -m tiebreak.experiments.object_lock --stores minio --examples 150 --steps 15 --seeds 0 1 2

Each seed selects a different, reproducible set of operation sequences; seed 0 is the fixed (derandomized) set.
A class found under one seed is ignored under the following seeds, so the seeds are not independent searches. For
every seed the result says whether the search ran to its end and how many examples were discarded because the
store's state could not be read. The result file is rewritten after every seed.
"""

import argparse
import time

from ..core import objectlock
from ..core.paths import ResultFile, env_info
from ..core.stores import STARTERS, StoreUnavailable, running


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--stores", nargs="+", required=True, choices=sorted(STARTERS), metavar="STORE")
    ap.add_argument("--examples", type=int, default=60, help="operation sequences per search (default 60)")
    ap.add_argument("--steps", type=int, default=12, help="operations per sequence (default 12)")
    ap.add_argument("--rounds", type=int, default=12, help="searches per seed; each finds at most one new class")
    ap.add_argument("--seeds", type=int, nargs="+", default=[0],
                    help="0 = the fixed derandomized set; any other integer = another reproducible set")
    ap.add_argument("--tag", default="", help="added to the result file name")
    args = ap.parse_args()
    out: dict = {}
    code = 0
    with ResultFile("object_lock", f"e5-{args.tag}" if args.tag else "e5", out) as rf:
        for name in args.stores:
            t0 = time.time()
            res = out[name] = {"store": name, "status": "running", "platform": env_info(), "examples": args.examples,
                               "steps": args.steps, "seeds": args.seeds, "violations": [], "per_seed": [],
                               "safety_classes": [], "op_stats": {}}
            found, ops = res["violations"], res["op_stats"]
            try:
                with running(STARTERS[name]) as st:
                    res.update(version=st.version, build=st.build)
                    prefix = f"ism-validation-ol-{name.replace('.', '-')}"[:50]
                    for seed in args.seeds:
                        row = {"seed": seed}
                        try:
                            new = objectlock.run(st.endpoint, f"{prefix}-s{seed}", args.examples, args.steps,
                                                 rounds=args.rounds, seed=seed or None,
                                                 ignore={f["class"] for f in found})
                            # every finding is kept with its seed, including a second seed's harness error
                            found += [dict(f, seed=seed) for f in new]
                            row.update(objectlock.search_report(), classes_found=[f["class"] for f in new])
                            for k, n in objectlock.stats().items():  # only counted when this seed's search ran
                                ops[k] = ops.get(k, 0) + n
                        except Exception as exc:  # noqa: BLE001  (e.g. the lock buckets could not be created)
                            row["error"] = f"{type(exc).__name__}: {str(exc)[:200]}"
                            code = max(code, 2)
                        res["per_seed"].append(row)
                        res["safety_classes"] = sorted({f["class"] for f in found if f["safety"]})
                        res["seconds"] = round(time.time() - t0, 1)
                        rf.save()
                res["status"] = "complete"
            except StoreUnavailable as exc:
                res.update(status="store unavailable", error=str(exc)[:300])
                code = max(code, 3)
            except Exception as exc:  # noqa: BLE001
                res.update(status="failed", error=f"{type(exc).__name__}: {str(exc)[:300]}")
                code = max(code, 2)
            res["op_stats"] = dict(sorted(ops.items()))
            res["searches_completed"] = sum(bool(r.get("completed")) for r in res["per_seed"])
            res["inconclusive_examples"] = sum(r.get("inconclusive_examples", 0) for r in res["per_seed"])
            rf.save()
            print(f"== {name} {res.get('version')}: {len(found)} violation classes, safety {res['safety_classes']}, "
                  f"searches completed {res['searches_completed']}/{len(args.seeds)}, "
                  f"examples discarded {res['inconclusive_examples']}, status {res['status']}", flush=True)
            for f in found:
                print(f"  [{'SAFETY' if f['safety'] else 'conformance'}] seed {f['seed']} {f['class']}: {f['detail']}",
                      flush=True)
                for line in f["minimal_sequence"]:
                    print("     ", line, flush=True)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
