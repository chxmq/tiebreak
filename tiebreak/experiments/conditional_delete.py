"""Confirm the concurrent conditional-delete finding. Usage: python -m tiebreak.experiments.conditional_delete --stores seaweedfs

Per versioning mode: the sequential behaviour, a control with a wrong ETag, the race with 2, 4 and 8 clients, and a
conditional update racing a conditional delete. The result file is rewritten after every versioning mode.
"""

import argparse

from ..core.delete_race import concurrent, delete_vs_update, sequential, wrong_etag_control
from ..core.paths import ResultFile, env_info
from ..core.race import make_bucket
from ..core.stores import STARTERS, StoreUnavailable, running


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--stores", nargs="+", required=True, choices=sorted(STARTERS), metavar="STORE")
    ap.add_argument("--rounds", type=int, default=50)
    ap.add_argument("--tag", default="", help="added to the result file name")
    args = ap.parse_args()
    out: dict = {}
    code = 0
    with ResultFile("conditional_delete", f"cond-delete-{args.tag}" if args.tag else "cond-delete", out) as rf:
        for name in args.stores:
            res = out[name] = {"store": name, "status": "running", "platform": env_info(), "cells": []}
            try:
                with running(STARTERS[name]) as st:
                    res.update(version=st.version, build=st.build)
                    for v in ("off", "enabled", "suspended"):
                        b = f"ism-validation-cdel-{v}"
                        actual = make_bucket(st.endpoint, b, v)
                        cell = {"versioning": v, "actual": actual, "sequential": sequential(st.endpoint, b),
                                "wrong_etag_control": wrong_etag_control(st.endpoint, b)}
                        for w in (2, 4, 8):
                            cell[f"concurrent_{w}"] = concurrent(st.endpoint, b, args.rounds, w)
                        cell["delete_vs_update"] = delete_vs_update(st.endpoint, b, args.rounds)
                        res["cells"].append(cell)
                        rf.save()
                        print(name, st.version, v, "seq", cell["sequential"], "| wrong-etag control bad rounds:",
                              cell["wrong_etag_control"]["rounds_where_wrong_etag_delete_succeeded_or_object_lost"],
                              "| multi-success rounds / evaluated:",
                              {w: f"{cell[f'concurrent_{w}']['rounds_with_multiple_successful_deletes']}/"
                                  f"{cell[f'concurrent_{w}']['rounds_evaluated']}" for w in (2, 4, 8)},
                              "| delete-vs-update both ok:", cell["delete_vs_update"]["both_succeeded"], flush=True)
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
