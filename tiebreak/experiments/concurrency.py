"""Linearizability matrix: record histories and check them, per store x versioning mode x workload x write path.

Usage: python -m tiebreak.experiments.concurrency --stores seaweedfs-4.51 --rounds 30 --writers 4

Workloads create, cas and mixed run through PutObject ("single") and CompleteMultipartUpload ("multipart"); cdelete,
churn and churn-nocd run through PutObject. Every history is judged under the strict and the lenient model and saved
next to the result file (<name>.histories.jsonl.gz), so any verdict can be re-checked offline:
    python -m tiebreak.experiments.recheck results/concurrency/<name>.histories.jsonl.gz

The result file is rewritten after every cell. Each cell also carries two single-client controls for its bucket:
`probe_passes` (conditional PutObject honoured one request at a time) and `delete_probe` (If-Match on DeleteObject
honoured one request at a time). A cdelete or churn cell on a store that fails the delete control shows a store that
ignores the header, not a race.

Exit code: 0 normally; with --fail-on, 1 if a round was flagged under that model; 2 if a cell failed or a search was
inconclusive; 3 if a store could not be started.
"""

import argparse
import time

from ..core.histories import conditional_delete_control, run_histories
from ..core.paths import ResultFile, append_histories, env_info
from ..core.race import make_bucket, single_client_probe
from ..core.stores import STARTERS, StoreUnavailable, running

BOTH_PATHS = ("create", "cas", "mixed")
WORKLOADS = ["create", "cas", "mixed", "cdelete", "churn", "churn-nocd"]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--stores", nargs="+", required=True, choices=sorted(STARTERS), metavar="STORE")
    ap.add_argument("--rounds", type=int, default=30, help="rounds per cell (default 30)")
    ap.add_argument("--writers", type=int, default=4, help="concurrent clients per round (default 4)")
    ap.add_argument("--versioning", nargs="+", default=["off", "enabled", "suspended"],
                    choices=["off", "enabled", "suspended"])
    ap.add_argument("--workloads", nargs="+", default=WORKLOADS, choices=WORKLOADS)
    ap.add_argument("--via", nargs="+", default=["single", "multipart"], choices=["single", "multipart"])
    ap.add_argument("--seed", type=int, default=0, help="seed of the clients' own choices in churn (default 0)")
    ap.add_argument("--payload-bytes", type=int, default=0, help="pad every object to this size (default: ~37 bytes)")
    ap.add_argument("--fail-on", choices=["never", "strict", "lenient"], default="never",
                    help="exit 1 if a round is flagged under this model (for automated checks)")
    ap.add_argument("--tag", default="", help="added to the result file name")
    args = ap.parse_args()
    if args.writers < 1 or args.rounds < 0:
        ap.error("--writers must be at least 1 and --rounds at least 0")
    out: dict = {}
    code = 0
    with ResultFile("concurrency", f"matrix-{args.tag}" if args.tag else "matrix", out) as rf:
        for name in args.stores:
            res = out[name] = {"store": name, "status": "running", "platform": env_info(), "writers": args.writers,
                               "rounds": args.rounds, "seed": args.seed, "cells": []}
            try:
                with running(STARTERS[name]) as st:
                    res.update(version=st.version, build=st.build)
                    for v in args.versioning:
                        bucket = f"ism-validation-{name.replace('.', '-')}-{v}"[:63]
                        actual = make_bucket(st.endpoint, bucket, v)
                        try:
                            probe = single_client_probe(st.endpoint, bucket).passes
                        except Exception as exc:  # noqa: BLE001
                            probe = f"error: {type(exc).__name__}"
                        delete_probe = conditional_delete_control(st.endpoint, bucket)
                        for wl in args.workloads:
                            for via in (args.via if wl in BOTH_PATHS else ["single"]):
                                t0 = time.time()
                                try:
                                    r = run_histories(st.endpoint, bucket, wl, via, args.rounds, args.writers,
                                                      seed=args.seed, payload_bytes=args.payload_bytes)
                                except Exception as exc:  # noqa: BLE001  (one cell fails; the others are kept)
                                    r = {"workload": wl, "via": via, "rounds": 0,
                                         "error": f"{type(exc).__name__}: {str(exc)[:200]}"}
                                    code = max(code, 2)
                                append_histories(rf.path, [{"store": name, "versioning": v, "workload": wl, "via": via,
                                                            **h} for h in r.pop("histories", [])])
                                r.update({"versioning": v, "versioning_actual": actual, "probe_passes": probe,
                                          "delete_probe": delete_probe, "seconds": round(time.time() - t0, 1)})
                                res["cells"].append(r)
                                rf.save()
                                if "error" in r:
                                    print(f"{name} v={v} {wl}/{via}: ERROR {r['error']}", flush=True)
                                    continue
                                if r["inconclusive_rounds"]:
                                    code = max(code, 2)
                                flagged = r["non_linearizable_rounds" + ("_lenient" if args.fail_on == "lenient" else "")]
                                if args.fail_on != "never" and flagged:
                                    code = max(code, 1)
                                spread = (r["send_spread_ms"] or {}).get("median")
                                print(f"{name} {st.version} v={v}({actual}) {wl}/{via}: "
                                      f"non-lin strict {r['non_linearizable_rounds']}/{r['evaluable_rounds']} "
                                      f"lenient {r['non_linearizable_rounds_lenient']}/{r['evaluable_rounds']} "
                                      f"no-contention={r['no_contention_rounds']} unknown-ops={r['unknown_outcome_ops']} "
                                      f"unsup={r['unsupported_ops']} spread={spread}ms probe={probe} "
                                      f"delete-probe={delete_probe['if_match_honoured']}", flush=True)
                res["status"] = "complete"
            except StoreUnavailable as exc:
                res.update(status="store unavailable", error=str(exc)[:300])
                code = max(code, 3)
                print(f"!! {name}: {res['error']}", flush=True)
            except Exception as exc:  # noqa: BLE001  (this store fails; the next one still runs)
                res.update(status="failed", error=f"{type(exc).__name__}: {str(exc)[:300]}")
                code = max(code, 2)
                print(f"!! {name}: {res['error']}", flush=True)
            rf.save()
    return code


if __name__ == "__main__":
    raise SystemExit(main())
