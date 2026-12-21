"""Targeted check (Versity Gateway): a conditional update and a conditional delete race on the same version.

Both send If-Match: <e0>. At most one may be acknowledged. The serious outcome we look for: the update is
acknowledged (200) but its bytes exist in no version of the key afterwards (an acknowledged write lost).
Every version's body is read back; transient read errors are counted separately, never as "lost".
"""

from __future__ import annotations

import sys
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor

import base64
import zlib

from botocore.config import Config
from botocore.exceptions import ClientError, FlexibleChecksumError

from ..core.histories import _result
from ..core.race import make_client


def _crc32_b64(b: bytes) -> str:
    return base64.b64encode(zlib.crc32(b).to_bytes(4, "big")).decode()


def _raw_client(ep):
    """Same as make_client but without response checksum validation, to inspect mismatching bodies."""
    import boto3
    return boto3.client("s3", endpoint_url=None if ep.is_aws else ep.url, aws_access_key_id=ep.access_key,
                        aws_secret_access_key=ep.secret_key, aws_session_token=ep.session_token,
                        region_name=ep.region, config=Config(retries={"total_max_attempts": 1},
                                                             s3={"addressing_style": "virtual" if ep.is_aws else "path"},
                                                             response_checksum_validation="when_required"))


def run(ep, bucket: str, rounds: int = 100, cond_put: bool = True, cond_del: bool = True) -> dict:
    ca, cb, c0 = make_client(ep), make_client(ep), make_client(ep)
    raw = _raw_client(ep)
    out = {"rounds": rounds, "both_acknowledged": 0, "acked_update_bytes_in_no_version": 0, "read_errors": 0,
           "checksum_mismatch_versions": 0, "outcomes": {}, "examples": [], "checksum_examples": []}
    for _ in range(rounds):
        k = f"lu-{uuid.uuid4().hex[:10]}"
        e0 = c0.put_object(Bucket=bucket, Key=k, Body=b"v0")["ETag"]
        new = b"v1-" + uuid.uuid4().hex.encode()
        bar = threading.Barrier(2)

        def upd():
            bar.wait()
            try:
                ca.put_object(Bucket=bucket, Key=k, Body=new, **({"IfMatch": e0} if cond_put else {}))
                return "ok"
            except Exception as exc:  # noqa: BLE001
                return _result(exc)

        def dele():
            bar.wait()
            try:
                cb.delete_object(Bucket=bucket, Key=k, **({"IfMatch": e0} if cond_del else {}))
                return "ok"
            except Exception as exc:  # noqa: BLE001
                return _result(exc)

        with ThreadPoolExecutor(2) as p:
            fu, fd = p.submit(upd), p.submit(dele)
            ru, rd = fu.result(), fd.result()
        key = f"{ru}/{rd}"
        out["outcomes"][key] = out["outcomes"].get(key, 0) + 1
        if ru == "ok" and rd == "ok":
            out["both_acknowledged"] += 1
        if ru != "ok":
            continue
        v = c0.list_object_versions(Bucket=bucket, Prefix=k)
        bodies, err = [], False
        for x in v.get("Versions", []):
            if x["Key"] != k:
                continue
            try:
                bodies.append(c0.get_object(Bucket=bucket, Key=k, VersionId=x["VersionId"])["Body"].read())
            except FlexibleChecksumError:
                # body does not match the checksum the store recorded for this version: inspect it
                g = raw.get_object(Bucket=bucket, Key=k, VersionId=x["VersionId"], ChecksumMode="ENABLED")
                body = g["Body"].read()
                bodies.append(body)
                out["checksum_mismatch_versions"] += 1
                if len(out["checksum_examples"]) < 3:
                    stored = g.get("ChecksumCRC32")
                    out["checksum_examples"].append({
                        "outcome": f"{ru}/{rd}", "version": x["VersionId"], "is_latest": x.get("IsLatest"),
                        "listed_size": x.get("Size"), "body": body.decode(errors="replace"),
                        "stored_crc32": stored, "crc32_of_body": _crc32_b64(body),
                        "stored_crc32_matches": "v0" if stored == _crc32_b64(b"v0") else
                                                ("new update" if stored == _crc32_b64(new) else "neither")})
            except ClientError:
                err = True
        if err:
            out["read_errors"] += 1
        elif new not in bodies:
            out["acked_update_bytes_in_no_version"] += 1
            if len(out["examples"]) < 3:
                out["examples"].append({"outcome": key,
                                        "versions": [(x["VersionId"], x.get("IsLatest"), x.get("Size"))
                                                     for x in v.get("Versions", []) if x["Key"] == k],
                                        "delete_markers": [(m["VersionId"], m.get("IsLatest"))
                                                           for m in v.get("DeleteMarkers", []) if m["Key"] == k],
                                        "bodies": [b.decode(errors="replace") for b in bodies]})
    return out


def main(argv: list[str] | None = None) -> int:
    """Usage: python -m tiebreak.experiments.lost_update [--store STORE] [--rounds N]
    The older positional form still works: python -m tiebreak.experiments.lost_update [store] [rounds]"""
    import argparse
    import json

    from ..core.paths import result_file
    from ..core.race import make_bucket
    from ..core.stores import STARTERS, running

    ap = argparse.ArgumentParser(
        prog="python3 -m tiebreak.experiments.lost_update" if sys.argv[0].endswith(".py") else None,
        description="A conditional update (PutObject If-Match) and a conditional delete (DeleteObject If-Match) race "
                    "on the same version, in buckets with versioning enabled, suspended and off. Counts rounds where "
                    "both were acknowledged and acknowledged updates whose bytes exist in no version afterwards. "
                    "Starts the store on a fixed 127.0.0.1 port with throwaway data.",
        epilog="Results: results/lost_update/lost-update-<store>-<unix time>.json. "
               "Store names: python3 -m tiebreak stores")
    ap.add_argument("store_pos", nargs="?", metavar="STORE",
                    help="older form of --store, kept so existing commands keep working")
    ap.add_argument("rounds_pos", nargs="?", type=int, metavar="ROUNDS",
                    help="older form of --rounds, kept so existing commands keep working")
    ap.add_argument("--store", choices=sorted(STARTERS), metavar="STORE",
                    help="registered store to start (default: versity)")
    ap.add_argument("--rounds", type=int, metavar="N", help="rounds per versioning mode (default: 100)")
    args = ap.parse_args(argv)
    if args.store and args.store_pos and args.store != args.store_pos:
        ap.error(f"two different stores given: {args.store_pos} and --store {args.store}")
    if args.store_pos and args.store_pos not in STARTERS:
        ap.error(f"unknown store '{args.store_pos}' (choose from: {', '.join(sorted(STARTERS))})")
    if args.rounds is not None and args.rounds_pos is not None and args.rounds != args.rounds_pos:
        ap.error(f"two different round counts given: {args.rounds_pos} and --rounds {args.rounds}")
    store = args.store or args.store_pos or "versity"
    rounds = next((r for r in (args.rounds, args.rounds_pos) if r is not None), 100)
    if rounds < 1:
        ap.error("rounds must be at least 1")
    with running(STARTERS[store]) as st:
        res = {}
        for mode in ("enabled", "suspended", "off"):
            b = f"ism-validation-lu-{mode}"
            make_bucket(st.endpoint, b, mode)
            res[mode] = r = run(st.endpoint, b, rounds)
            print(f"{store} {st.version} {mode}: both acknowledged {r['both_acknowledged']}/{r['rounds']}; "
                  f"acknowledged update missing from every version {r['acked_update_bytes_in_no_version']}; "
                  f"read errors {r['read_errors']}; outcomes {r['outcomes']}", flush=True)
        path = result_file("lost_update", f"lost-update-{store}")
        json.dump(res, open(path, "w"), indent=1)
    print("saved:", path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
