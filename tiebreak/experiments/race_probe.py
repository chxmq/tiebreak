"""Run the pilot experiments (E1, E2, E2m, E2b) against local stores and record aggregate results.

Usage: python -m tiebreak.experiments.race_probe --stores minio seaweedfs --rounds 100 --writers 8
"""

import argparse
import json
import time

from ..core.race import (
    cas_race,
    create_race,
    ensure_bucket,
    multipart_create_race,
    single_client_probe,
    summarize_cas,
    summarize_create,
)
from ..core.paths import result_file
from ..core.stores import STARTERS, running


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stores", nargs="+", default=["minio", "seaweedfs"], choices=sorted(STARTERS))
    ap.add_argument("--rounds", type=int, default=100)
    ap.add_argument("--writers", type=int, default=8)
    ap.add_argument("--only", nargs="+", default=["E1", "E2", "E2m", "E2b"], choices=["E1", "E2", "E2m", "E2b"])
    args = ap.parse_args()
    all_results = {}
    for name in args.stores:
        t0 = time.time()
        with running(STARTERS[name]) as st:
            bucket = f"ism-validation-{name}"
            ensure_bucket(st.endpoint, bucket)
            res = {"store": name, "version": st.version, "rounds": args.rounds, "writers": args.writers}
            if "E1" in args.only:
                probe = single_client_probe(st.endpoint, bucket)
                res["E1_probe"] = {"if_none_match_second_put": probe.if_none_match_second_put,
                                   "if_match_wrong_etag": probe.if_match_wrong_etag,
                                   "if_match_right_etag": probe.if_match_right_etag, "passes": probe.passes}
            if "E2" in args.only:
                res["E2_create_race"] = summarize_create(create_race(st.endpoint, bucket, args.rounds, args.writers))
            if "E2m" in args.only:
                res["E2m_multipart_create_race"] = summarize_create(multipart_create_race(st.endpoint, bucket, args.rounds, min(args.writers, 4)))
            if "E2b" in args.only:
                res["E2b_cas_race"] = summarize_cas(cas_race(st.endpoint, bucket, max(10, args.rounds // 2), args.writers))
            res["seconds"] = round(time.time() - t0, 1)
        all_results[name] = res
        print(json.dumps(res, indent=1), flush=True)
    path = result_file("race_probe", "pilot")
    json.dump(all_results, open(path, "w"), indent=1)
    print("saved:", path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
