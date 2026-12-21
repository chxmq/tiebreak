"""Run the single-client conformance checks per store. Usage: python -m tiebreak.experiments.conformance_checks --stores minio

The result file is rewritten after every store; a store that cannot be started is recorded and the next one runs.
"""

import argparse

from ..core import conformance
from ..core.paths import ResultFile, env_info
from ..core.stores import STARTERS, StoreUnavailable, running


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--stores", nargs="+", required=True, choices=sorted(STARTERS), metavar="STORE")
    ap.add_argument("--tag", default="", help="added to the result file name")
    args = ap.parse_args()
    out: dict = {}
    code = 0
    with ResultFile("conformance", f"conformance-{args.tag}" if args.tag else "conformance", out) as rf:
        for name in args.stores:
            res = out[name] = {"store": name, "status": "running", "platform": env_info(), "checks": []}
            try:
                with running(STARTERS[name]) as st:
                    res.update(version=st.version, build=st.build)
                    res["checks"] = conformance.run(st.endpoint, f"ism-validation-cf-{name.replace('.', '-')}"[:45])
                res["status"] = "complete"
            except StoreUnavailable as exc:
                res.update(status="store unavailable", error=str(exc)[:300])
                code = max(code, 3)
            except Exception as exc:  # noqa: BLE001
                res.update(status="failed", error=f"{type(exc).__name__}: {str(exc)[:300]}")
                code = max(code, 2)
            rf.save()
            checks = res["checks"]
            bad = [r for r in checks if not r["ok"]]
            print(f"== {name} {res.get('version')}: {len(checks) - len(bad)}/{len(checks)} match documented S3 behaviour"
                  + (f" [{res['status']}: {res.get('error')}]" if res["status"] != "complete" else ""), flush=True)
            for r in bad:
                print(f"   {r['id']} {r['check']}: expected {r['expected']}, got {r['observed']}"
                      f"{'' if r['side_effect_ok'] else ' (WRONG SIDE EFFECT)'}", flush=True)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
