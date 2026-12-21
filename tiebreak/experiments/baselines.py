"""Run the two baselines (E1 single-client probe, MSST-S3 ports) repeatedly per store, to estimate how often each
detects the known bug present in that build. Nondeterministic placement (multi-pool) makes detection probabilistic.

Usage: python -m tiebreak.experiments.baselines --stores minio-pools seaweedfs-4.51 --repeats 10
"""

import argparse
from collections import Counter

from ..core.baseline_msst import run_suite
from ..core.race import ensure_bucket, single_client_probe
from ..core.paths import ResultFile, env_info
from ..core.stores import STARTERS, running


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stores", nargs="+", required=True, choices=sorted(STARTERS))
    ap.add_argument("--repeats", type=int, default=10)
    ap.add_argument("--tag", default="")
    args = ap.parse_args()
    out: dict = {}
    with ResultFile("baselines", f"baselines-{args.tag}" if args.tag else "baselines", out) as rf:
        for name in args.stores:
            run_store(name, args.repeats, out)
            rf.save()
    return 0


def run_store(name: str, repeats: int, out: dict) -> None:
    with running(STARTERS[name]) as st:
        bucket = f"ism-validation-base-{name.replace('.', '-')}"[:63]
        ensure_bucket(st.endpoint, bucket)
        probe_pass = 0
        per_test: dict[str, Counter] = {}
        suite_fail_runs = 0
        for _ in range(repeats):
            probe_pass += single_client_probe(st.endpoint, bucket).passes
            res = run_suite(st.endpoint)
            suite_fail_runs += any(v.startswith("fail") for v in res.values())
            for t, v in res.items():
                per_test.setdefault(t, Counter())[v.split(":")[0]] += 1
                if v.startswith("fail"):
                    per_test[t]["example: " + v[:150]] = 1
        out[name] = {"store": name, "version": st.version, "build": st.build, "platform": env_info(),
                     "status": "complete", "repeats": repeats,
                     "probe_pass_runs": probe_pass, "msst_runs_with_any_failure": suite_fail_runs,
                     "msst_per_test": {t: dict(c) for t, c in per_test.items()}}
    r = out[name]
    print(f"== {name} {r['version']}: probe passed {r['probe_pass_runs']}/{repeats}; "
          f"MSST-port runs with a failure {r['msst_runs_with_any_failure']}/{repeats}", flush=True)
    for t, c in r["msst_per_test"].items():
        if any(k.startswith("fail") or k.startswith("example") for k in c):
            print("   ", t, c, flush=True)


if __name__ == "__main__":
    raise SystemExit(main())
