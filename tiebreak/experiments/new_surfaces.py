"""Bug hunt on operations not yet raced: conditional CopyObject (create / CAS) and conditional DeleteObjects.

    python -m tiebreak.experiments.new_surfaces --stores seaweedfs versity --rounds 30

Each store also gets a single-client sanity check of the same operation, so a store that simply ignores the condition
(already visible one request at a time) is not mistaken for a race. The result file is rewritten after every cell.
"""

from __future__ import annotations

import argparse
import uuid

from ..core.extra_races import batch_delete, copy_cas, copy_create
from ..core.histories import _result
from ..core.paths import ResultFile, env_info
from ..core.race import make_bucket, make_client
from ..core.stores import STARTERS, StoreUnavailable, running


def single_client(ep, bucket: str) -> dict:
    """The same conditions one request at a time: second create-copy must fail; stale-ETag copy and batch delete too."""
    c = make_client(ep)
    out = {}
    src = f"s-{uuid.uuid4().hex[:8]}"
    c.put_object(Bucket=bucket, Key=src, Body=b"s")
    dst = f"d-{uuid.uuid4().hex[:8]}"
    first = c.copy_object(Bucket=bucket, Key=dst, CopySource={"Bucket": bucket, "Key": src}, IfNoneMatch="*")
    try:
        c.copy_object(Bucket=bucket, Key=dst, CopySource={"Bucket": bucket, "Key": src}, IfNoneMatch="*")
        out["copy_create_second"] = "ok"
    except Exception as exc:  # noqa: BLE001
        out["copy_create_second"] = _result(exc)
    e0 = first["CopyObjectResult"]["ETag"]
    c.put_object(Bucket=bucket, Key=dst, Body=b"changed")
    try:
        c.copy_object(Bucket=bucket, Key=dst, CopySource={"Bucket": bucket, "Key": src}, IfMatch=e0)
        out["copy_cas_stale"] = "ok"
    except Exception as exc:  # noqa: BLE001
        out["copy_cas_stale"] = _result(exc)
    k = f"b-{uuid.uuid4().hex[:8]}"
    e = c.put_object(Bucket=bucket, Key=k, Body=b"x")["ETag"]
    c.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k, "ETag": e}]})
    r = c.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k, "ETag": e}]})
    out["batch_delete_second"] = "ok" if r.get("Deleted") else "refused"
    out["sequential_correct"] = (out["copy_create_second"] == "412" and out["copy_cas_stale"] == "412"
                                 and out["batch_delete_second"] == "refused")
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--stores", nargs="+", required=True, choices=sorted(STARTERS), metavar="STORE")
    ap.add_argument("--rounds", type=int, default=30)
    ap.add_argument("--writers", type=int, default=4)
    ap.add_argument("--versioning", nargs="+", default=["off", "enabled"], choices=["off", "enabled", "suspended"])
    ap.add_argument("--tag", default="", help="added to the result file name")
    args = ap.parse_args()
    out: dict = {}
    code = 0
    with ResultFile("new_surfaces", f"new-surfaces-{args.tag}" if args.tag else "new-surfaces", out) as rf:
        for name in args.stores:
            res = out[name] = {"store": name, "status": "running", "platform": env_info(), "cells": []}
            try:
                with running(STARTERS[name]) as st:
                    res.update(version=st.version, build=st.build)
                    for v in args.versioning:
                        b = f"ism-validation-ns-{v}-{uuid.uuid4().hex[:4]}"
                        make_bucket(st.endpoint, b, v)
                        cell = {"versioning": v}
                        try:
                            cell["single_client"] = single_client(st.endpoint, b)
                        except Exception as exc:  # noqa: BLE001  (e.g. the operation is not implemented)
                            cell["single_client"] = {"sequential_correct": None,
                                                     "error": f"{type(exc).__name__}: {str(exc)[:160]}"}
                        for label, probe in (("copy_create", copy_create), ("copy_cas", copy_cas),
                                             ("batch_delete", batch_delete)):
                            cell[label] = probe(st.endpoint, b, args.rounds, args.writers)
                        res["cells"].append(cell)
                        rf.save()
                        cc, cs, bd = cell["copy_create"], cell["copy_cas"], cell["batch_delete"]
                        print(f"{name} {st.version} v={v}: single-client correct="
                              f"{cell['single_client']['sequential_correct']} | "
                              f"copy-create multi {cc['rounds_with_multiple_winners']}/{cc['rounds_evaluated']} | "
                              f"copy-CAS multi {cs['rounds_with_multiple_winners']}/{cs['rounds_evaluated']} | "
                              f"batch-delete multi {bd['rounds_with_multiple_successes']}/{bd['rounds_evaluated']}",
                              flush=True)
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
