"""Before/after check of the three conditional-delete variants addressed by SeaweedFS PR #12624.

Usage: python -m tiebreak.experiments.fix_verification --stores seaweedfs seaweedfs-fix-versioned-conditional-delete
"""

import argparse

from ..core.delete_race import concurrent, concurrent_versionid
from ..core.race import make_bucket
from ..core.paths import ResultFile, env_info
from ..core.stores import STARTERS, running


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stores", nargs="+", required=True, choices=sorted(STARTERS))
    ap.add_argument("--rounds", type=int, default=50)
    args = ap.parse_args()
    out: dict = {}
    with ResultFile("fix_verification", "fix-variants", out) as rf:
        for name in args.stores:
            run_store(name, args.rounds, out)
            rf.save()
    return 0


def run_store(name: str, rounds: int, out: dict) -> None:
    with running(STARTERS[name]) as st:
        cells = []
        for v in ("enabled", "suspended"):
            b = f"ism-validation-fixv-{v}"
            make_bucket(st.endpoint, b, v)
            for w in (2, 8):
                c = {"versioning": v, "writers": w,
                     "no_versionid": concurrent(st.endpoint, b, rounds, w)["rounds_with_multiple_successful_deletes"],
                     "versionid_single": concurrent_versionid(st.endpoint, b, rounds, w, False),
                     "versionid_list": concurrent_versionid(st.endpoint, b, rounds, w, True)}
                cells.append(c)
                vs = c["versionid_single"].get("rounds_with_multiple_successful_deletes", c["versionid_single"])
                vl = c["versionid_list"].get("rounds_with_multiple_successful_deletes", c["versionid_list"])
                print(f"{name} v={v} clients={w}: no-versionId {c['no_versionid']}/{rounds} | "
                      f"versionId {vs}/{rounds} | versionId+ETag-list {vl}/{rounds}", flush=True)
        out[name] = {"store": name, "version": st.version, "build": st.build, "platform": env_info(),
                     "status": "complete", "cells": cells}


if __name__ == "__main__":
    raise SystemExit(main())
