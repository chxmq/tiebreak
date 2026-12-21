#!/usr/bin/env python3
"""Run the standalone reproduction scripts (repro/, boto3 only, no harness code) against freshly started stores and
write their console output to results/standalone_repro/standalone-repro-<date>.out, one block per run:

    store <name> <version>
    $ python3 repro/<script>.py <endpoint> [rounds]
    <the script's output>
    exit code: <n>

    python3 scripts/run_standalone_repro.py            (uses the stores registered in tiebreak/core/stores.py)
"""

import datetime as dt
import os
import importlib
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
importlib.import_module("tiebreak.experiments.object_lock_races")  # registers versity-1.12.0 and ceph-v21.2.1
from tiebreak.core.paths import RESULTS  # noqa: E402
from tiebreak.core.stores import STARTERS, running  # noqa: E402

RUNS = [  # (store, script, extra arguments)
    ("seaweedfs", "repro/seaweedfs_12619_conditional_delete.py", ["50"]),
    ("seaweedfs-fix-versioned-conditional-delete", "repro/seaweedfs_12619_conditional_delete.py", ["50"]),
    ("seaweedfs-4.59", "repro/seaweedfs_12619_conditional_delete.py", ["50"]),
    ("versity", "repro/versity_2200_lost_version.py", []),
    ("versity", "repro/versity_2200_lost_version.py", []),
    ("versity", "repro/versity_2200_lost_version.py", []),
    ("versity-1.12.0", "repro/versity_2200_lost_version.py", []),
    ("ceph-v21.2.1", "repro/object_lock_vs_delete.py", ["30"]),
    ("versity-1.12.0", "repro/object_lock_vs_delete.py", ["30"]),
    ("seaweedfs-4.59", "repro/object_lock_vs_delete.py", ["300"]),
    ("minio", "repro/object_lock_vs_delete.py", ["30"]),
    ("rustfs", "repro/object_lock_vs_delete.py", ["30"]),
]


def main() -> int:
    only = set(sys.argv[1:])
    folder = os.path.join(RESULTS, "standalone_repro")
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, f"standalone-repro-{dt.date.today().isoformat()}.out")
    with open(path, "a", encoding="utf-8") as out:
        for name, script, extra in RUNS:
            if only and name not in only:
                continue
            with running(STARTERS[name]) as st:
                env = {**os.environ, "S3_ACCESS_KEY": st.endpoint.access_key, "S3_SECRET_KEY": st.endpoint.secret_key}
                r = subprocess.run([sys.executable, os.path.join(ROOT, script), st.endpoint.url, *extra], env=env,
                                   capture_output=True, text=True, cwd=ROOT)
            block = (f"store {name} {st.version}\n$ python3 {script} <endpoint> {' '.join(extra)}".rstrip() + "\n"
                     + r.stdout + (r.stderr if r.returncode not in (0, 1) else "") + f"exit code: {r.returncode}\n")
            out.write(block)
            out.flush()
            print(block, flush=True)
    print("written:", path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
