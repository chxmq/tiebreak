"""Positive and negative controls for the Object Lock model.

    python -m tiebreak.experiments.object_lock_controls --store minio

Negative control: the unmodified store (expected: no SAFETY class). Positive controls: one seeded fault at a time
(core/faulty_client.py); the model must report the SAFETY class that the fault should cause. A positive control
counts as detected only if that class was NOT already reported for the unmodified store, and as inconclusive if its
search could not run. If the negative control reports a SAFETY class, the controls are invalid and the exit code
is 1. The result file is rewritten after every control.
"""

import argparse
import time

from ..core import objectlock
from ..core.faulty_client import FAULTS, FaultyClient
from ..core.paths import ResultFile, env_info
from ..core.stores import STARTERS, running


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--store", default="minio", choices=sorted(STARTERS), metavar="STORE")
    ap.add_argument("--examples", type=int, default=150)
    ap.add_argument("--steps", type=int, default=15)
    args = ap.parse_args()
    out = {"store": args.store, "platform": env_info(), "examples": args.examples, "steps": args.steps, "controls": []}
    with ResultFile("object_lock", f"controls-{args.store}", out) as rf, running(STARTERS[args.store]) as st:
        out.update(version=st.version, build=st.build)
        negative: set[str] = set()
        for fault in [None, *FAULTS]:  # the unmodified store first: its classes are the baseline
            t0 = time.time()
            prefix = f"ism-validation-olc-{(fault or 'none').replace('_', '-')}"[:50]
            found = objectlock.run(st.endpoint, prefix, args.examples, args.steps, rounds=12,
                                   wrap_client=(lambda c, f=fault: FaultyClient(c, f)) if fault else None,
                                   stop_on_safety=bool(fault))
            report = objectlock.search_report()
            safety = [f for f in found if f["safety"]]
            broken = [f["class"] for f in found if f["class"] in ("harness_error", "search_incomplete")]
            if fault is None:
                negative = {f["class"].split(":")[0] for f in safety}
            expected = FAULTS.get(fault, ())
            hit = [f for f in safety if f["class"].split(":")[0] in expected
                   and f["class"].split(":")[0] not in negative]
            row = {"fault": fault or "none (unmodified store)", "expected_safety_classes": list(expected),
                   "safety_classes_found": [f["class"] for f in safety],
                   "detected": None if fault is None else (True if hit else (None if broken else False)),
                   "verdict": ("negative control" if fault is None else "detected" if hit
                               else "inconclusive" if broken else "NOT detected"),
                   "minimal_sequence": hit[0]["minimal_sequence"] if hit else None,
                   "other_classes": [f["class"] for f in found if not f["safety"]],
                   "search": report, "seconds": round(time.time() - t0, 1)}
            out["controls"].append(row)
            out["negative_control_clean"] = not negative
            rf.save()
            print(f"{args.store} fault={row['fault']}: safety found {row['safety_classes_found']} "
                  f"-> {row['verdict']} ({row['seconds']} s, {report.get('inconclusive_examples', 0)} examples discarded)",
                  flush=True)
            if hit:
                for line in hit[0]["minimal_sequence"]:
                    print("     ", line, flush=True)
        out["detected"] = sum(r["detected"] is True for r in out["controls"])
        out["positive_controls"] = len(FAULTS)
    if negative:
        print(f"CONTROLS INVALID: the unmodified store already shows {sorted(negative)}", flush=True)
        return 1
    return 0 if out["detected"] == len(FAULTS) else 2


if __name__ == "__main__":
    raise SystemExit(main())
