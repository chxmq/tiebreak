"""Re-check saved histories offline, under both models, and compare with the verdicts recorded when they were taken.

    python -m tiebreak.experiments.recheck results/concurrency/<name>.histories.jsonl.gz [more files ...]

Needs no store: it reads the per-round histories written by the matrix runner and runs the checker again.
"""

import gzip
import json
import sys

from ..core.histories import ops_from_records
from ..core.linearizability import judge


def recheck(path: str) -> dict:
    """Verdicts are True (linearizable), False (not) or None (search budget exhausted), as when they were recorded."""
    cells: dict[tuple, dict] = {}
    mismatches = 0
    with gzip.open(path, "rt") as f:
        for line in f:
            h = json.loads(line)
            v = judge(ops_from_records(h["ops"]))
            mismatches += (v["strict"], v["lenient"]) != (h["strict"], h["lenient"])
            # matrix histories carry versioning/workload/via; crash histories carry trial/key
            key = (h["store"], h.get("versioning", "-"), h.get("workload", "crash"), h.get("via", "-"))
            c = cells.setdefault(key, {"rounds": 0, "strict": 0, "lenient": 0, "inconclusive": 0})
            c["rounds"] += 1
            c["strict"] += v["strict"] is False
            c["lenient"] += v["lenient"] is False
            c["inconclusive"] += v["strict"] is None
    return {"file": path, "histories": sum(c["rounds"] for c in cells.values()),
            "verdicts_differing_from_recorded": mismatches,
            "cells": [{"store": k[0], "versioning": k[1], "workload": k[2], "via": k[3], **v}
                      for k, v in sorted(cells.items())]}


def main() -> int:
    if len(sys.argv) < 2:
        print(__doc__)
        return 2
    bad = 0
    for path in sys.argv[1:]:
        r = recheck(path)
        bad += r["verdicts_differing_from_recorded"]
        print(f"{path}: {r['histories']} histories re-checked, "
              f"{r['verdicts_differing_from_recorded']} verdicts differ from the recorded ones")
        for c in r["cells"]:
            print(f"  {c['store']:44s} {c['versioning']:9s} {c['workload']:10s} {c['via']:9s} "
                  f"non-linearizable strict {c['strict']:3d}/{c['rounds']}  lenient {c['lenient']:3d}/{c['rounds']}")
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
