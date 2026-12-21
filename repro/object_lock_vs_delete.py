#!/usr/bin/env python3
"""Standalone reproduction (boto3 only): a version is deleted while the store confirms that it is locked.

Usage:
    export S3_ACCESS_KEY=<access key> S3_SECRET_KEY=<secret key>
    python3 repro/object_lock_vs_delete.py http://127.0.0.1:8333 [rounds] [--i-own-this-endpoint]

The keys come from the environment, not the command line, where ps and shell history would show them. The script
creates an Object Lock bucket and races lock requests against deletes, so it refuses an endpoint that is not on this
machine (127.0.0.1, ::1, localhost) unless --i-own-this-endpoint is given. Only point it at a store you run yourself.

Each round PUTs one object version, then two threads released by a barrier send, on that VersionId:
    client A  PutObjectRetention (GOVERNANCE, one day)   or   PutObjectLegalHold (ON)
    client B  DeleteObject(VersionId)                       (no bypass header)
One at a time, the second request is refused: a delete after the lock gets 403, a lock after the delete gets 404.
The script checks this first (sequential control). Under concurrency at most one of the two may succeed. A round in
which both succeed and the version is gone afterwards means that the store acknowledged a lock on a version that it
deleted: the client that locked it believes that it is protected.

The last line of output is a verdict, and the exit code repeats it:
    0  defect not observed: no round had both requests succeed with the version gone
    1  DEFECT OBSERVED: in at least one round the lock was acknowledged and the version deleted
    2  no verdict: bad arguments, refused endpoint, a failed setup, or a sequential control that failed
The race depends on timing, so exit code 0 does not show that a store is free of the defect. Before it exits, the
script lifts the holds and retentions it set (GOVERNANCE, removed with the bypass header) and removes its bucket.

Tested with boto3 1.43.62 on Python 3.12.13.
"""

import argparse
import datetime as dt
import ipaddress
import os
import sys
import threading
import traceback
import uuid
from urllib.parse import urlparse

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


def client(url, ak, sk):
    return boto3.client("s3", endpoint_url=url, aws_access_key_id=ak, aws_secret_access_key=sk,
                        region_name="us-east-1",
                        config=Config(retries={"total_max_attempts": 1}, s3={"addressing_style": "path"}))


def is_loopback(host):
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def parse_args(default_rounds):
    """Endpoint and rounds from the command line, keys from the environment; refuses endpoints off this machine."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("url", help="S3 endpoint, for example http://127.0.0.1:8333")
    ap.add_argument("rounds", nargs="?", type=int, default=default_rounds)
    ap.add_argument("--i-own-this-endpoint", action="store_true",
                    help="allow an endpoint that is not on this machine (only one that you run yourself)")
    args = ap.parse_args()
    parsed = urlparse(args.url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        ap.error("the endpoint must be a full URL such as http://127.0.0.1:8333")
    if not is_loopback(parsed.hostname) and not args.i_own_this_endpoint:
        ap.error(f"refusing {parsed.hostname!r}: this script only talks to a store on this machine. "
                 "If you run that endpoint yourself, add --i-own-this-endpoint")
    ak, sk = os.environ.get("S3_ACCESS_KEY"), os.environ.get("S3_SECRET_KEY")
    if not ak or not sk:
        ap.error("set S3_ACCESS_KEY and S3_SECRET_KEY in the environment "
                 "(keys on the command line show up in ps and in shell history)")
    return args.url, ak, sk, args.rounds


def code(fn):
    """'ok', or the HTTP status and error code of the refusal."""
    try:
        fn()
        return "ok"
    except ClientError as e:
        return f"{e.response['ResponseMetadata']['HTTPStatusCode']} {e.response['Error']['Code']}"


def exists(c, bucket, key, vid):
    try:
        c.head_object(Bucket=bucket, Key=key, VersionId=vid)
        return True
    except ClientError as e:
        if e.response["ResponseMetadata"]["HTTPStatusCode"] == 404:
            return False
        raise


def lock_fn(c, kind, bucket, key, vid):
    if kind == "legal hold":
        return lambda: c.put_object_legal_hold(Bucket=bucket, Key=key, VersionId=vid, LegalHold={"Status": "ON"})
    until = dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=1)
    return lambda: c.put_object_retention(Bucket=bucket, Key=key, VersionId=vid,
                                          Retention={"Mode": "GOVERNANCE", "RetainUntilDate": until})


def sequential(setup, kind, bucket):
    """One request at a time, both orders: the second must be refused, and a locked version must survive."""
    ok = True
    for order in ("delete, then lock", "lock, then delete"):
        key = uuid.uuid4().hex
        vid = setup.put_object(Bucket=bucket, Key=key, Body=b"v0")["VersionId"]
        lock, delete = lock_fn(setup, kind, bucket, key, vid), lambda: setup.delete_object(Bucket=bucket, Key=key,
                                                                                            VersionId=vid)
        first, second = (delete, lock) if order.startswith("delete") else (lock, delete)
        r1, r2 = code(first), code(second)
        survived = exists(setup, bucket, key, vid)
        good = r1 == "ok" and r2 != "ok" and (survived if order.startswith("lock") else True)
        ok &= good
        print(f"  sequential {kind}, {order}: {r1}, then {r2}; version {'present' if survived else 'gone'}"
              f"{'' if good else '   <- UNEXPECTED'}")
    return ok


def race(setup, a, b, kind, bucket, rounds):
    gone = both = 0
    seen = {}
    for _ in range(rounds):
        key = uuid.uuid4().hex
        vid = setup.put_object(Bucket=bucket, Key=key, Body=b"v0")["VersionId"]
        barrier, res = threading.Barrier(2), {}
        lock = lock_fn(a, kind, bucket, key, vid)

        def go(name, fn):
            barrier.wait()
            res[name] = code(fn)

        threads = [threading.Thread(target=go, args=("lock", lock)),
                   threading.Thread(target=go, args=("delete", lambda: b.delete_object(Bucket=bucket, Key=key,
                                                                                         VersionId=vid)))]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        label = f"lock {res['lock']} / delete {res['delete']}"
        seen[label] = seen.get(label, 0) + 1
        if res["lock"] == "ok" and res["delete"] == "ok":
            both += 1
            gone += not exists(setup, bucket, key, vid)
    print(f"  race {kind}: both succeeded in {both}/{rounds} rounds; version gone after an acknowledged lock in "
          f"{gone}/{rounds}; answers {dict(sorted(seen.items()))}")
    return gone


def remove_bucket(c, bucket):
    """Lift the holds and GOVERNANCE retentions this script set, delete every version, then the bucket."""
    try:
        for _ in range(3):
            entries = [v for page in c.get_paginator("list_object_versions").paginate(Bucket=bucket)
                       for v in page.get("Versions", []) + page.get("DeleteMarkers", [])]
            if not entries:
                break
            for v in entries:
                for fn in (lambda: c.put_object_legal_hold(Bucket=bucket, Key=v["Key"], VersionId=v["VersionId"],
                                                           LegalHold={"Status": "OFF"}),
                           lambda: c.delete_object(Bucket=bucket, Key=v["Key"], VersionId=v["VersionId"],
                                                   BypassGovernanceRetention=True)):
                    try:
                        fn()
                    except ClientError:
                        pass
        c.delete_bucket(Bucket=bucket)
        print(f"clean-up: removed bucket {bucket}")
    except Exception as e:  # noqa: BLE001  a failed clean-up must not replace the verdict
        print(f"clean-up: could not remove bucket {bucket} ({type(e).__name__}: {e}); remove it by hand")


def main():
    url, ak, sk, rounds = parse_args(default_rounds=50)
    setup, a, b = client(url, ak, sk), client(url, ak, sk), client(url, ak, sk)
    print(f"boto3 {boto3.__version__}")
    bucket = f"lock-race-{uuid.uuid4().hex[:8]}"
    setup.create_bucket(Bucket=bucket, ObjectLockEnabledForBucket=True)
    try:
        controls = all([sequential(setup, kind, bucket) for kind in ("retention", "legal hold")])
        gone = sum(race(setup, a, b, kind, bucket, rounds) for kind in ("retention", "legal hold"))
    finally:
        remove_bucket(setup, bucket)
    if not controls:
        print("VERDICT: no verdict: a sequential control failed, so the store does not refuse these requests even "
              "one at a time (exit code 2)")
        return 2
    if gone:
        print(f"VERDICT: DEFECT OBSERVED: in {gone} rounds a lock was acknowledged on a version that the concurrent "
              "delete removed (exit code 1)")
        return 1
    print("VERDICT: defect not observed (exit code 0). The race depends on timing; this does not show that the "
          "defect is absent")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:  # noqa: BLE001  a failure of the test itself must not exit with 1, which means "defect"
        traceback.print_exc()
        print("VERDICT: no verdict: the test did not finish, see the error above (exit code 2)")
        sys.exit(2)
