#!/usr/bin/env python3
"""Standalone reproduction: concurrent DeleteObject with If-Match on the same ETag (no harness code, only boto3).

Usage:
    export S3_ACCESS_KEY=<access key> S3_SECRET_KEY=<secret key>
    python3 repro/seaweedfs_12619_conditional_delete.py http://127.0.0.1:8333 [rounds] [--i-own-this-endpoint]

The keys come from the environment, not the command line, where ps and shell history would show them. For a real
secret, `read -rs S3_SECRET_KEY && export S3_SECRET_KEY` keeps it out of shell history. The script creates buckets
and races deletes, so it refuses an endpoint that is not on this machine (127.0.0.1, ::1, localhost) unless
--i-own-this-endpoint is given. Only point it at a store you run yourself.

For each versioning mode (off / Enabled / Suspended) it PUTs one object, then two threads released by a barrier both
send DeleteObject(Key, IfMatch=<that object's ETag>). Exactly one should succeed; the other should fail (412, or
404 / 409 per the AWS docs). It counts rounds where both got HTTP 204, and confirms with ListObjectVersions how many
delete markers the key ended up with (Enabled mode). SDK retries are disabled (total_max_attempts=1).

The last line of output is a verdict, and the exit code repeats it:
    0  defect not observed: exactly one delete succeeded in every round
    1  DEFECT OBSERVED: both deletes succeeded in at least one round
    2  no verdict: bad arguments, refused endpoint, a failed request, or a round in which neither delete succeeded
SeaweedFS 4.53 gives exit code 1 (both deletes succeed in most rounds with versioning Enabled or Suspended, in none
with versioning off; the counts vary from run to run). The fix branch of PR #12624 (commit 3694c5c4) gives 0, at
about 1 s per round with versioning on; the fix was released in 4.54, which we did not test.
Before it exits, the script removes the buckets it created, with every version and delete marker in them.

Tested with boto3 1.43.62 on Python 3.12.13. A boto3 whose DeleteObject has no IfMatch parameter is refused at start.
"""

import argparse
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
                        config=Config(retries={"total_max_attempts": 1, "mode": "standard"},
                                      s3={"addressing_style": "path"}))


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
        ap.error("the endpoint must be a full URL such as http://127.0.0.1:8333")  # ap.error exits with code 2
    if not is_loopback(parsed.hostname) and not args.i_own_this_endpoint:
        ap.error(f"refusing {parsed.hostname!r}: this script only talks to a store on this machine. "
                 "If you run that endpoint yourself, add --i-own-this-endpoint")
    ak, sk = os.environ.get("S3_ACCESS_KEY"), os.environ.get("S3_SECRET_KEY")
    if not ak or not sk:
        ap.error("set S3_ACCESS_KEY and S3_SECRET_KEY in the environment "
                 "(keys on the command line show up in ps and in shell history)")
    return args.url, ak, sk, args.rounds


def remove_bucket(c, bucket):
    """Delete every version and delete marker in a bucket that this script created, then the bucket."""
    try:
        for _ in range(5):  # list again after each pass: a store with a delete race may list an id it then refuses
            pages = list(c.get_paginator("list_object_versions").paginate(Bucket=bucket))
            markers = [m for page in pages for m in page.get("DeleteMarkers", [])]
            entries = [v for page in pages for v in page.get("Versions", [])] + markers
            if not entries:
                break
            for m in markers:
                if m["VersionId"] == "null":
                    # SeaweedFS 4.53 answers 204 to the delete of a null delete marker (Suspended bucket) but keeps
                    # it. Replacing the marker with a null version first works there and under Amazon S3's rules.
                    c.put_object(Bucket=bucket, Key=m["Key"], Body=b"")
            for v in entries:
                try:
                    c.delete_object(Bucket=bucket, Key=v["Key"], VersionId=v["VersionId"])
                except ClientError:
                    pass  # listed again, and tried again, in the next pass
        c.delete_bucket(Bucket=bucket)
        return True
    except Exception as e:  # noqa: BLE001  a failed clean-up must not replace the verdict
        print(f"clean-up: could not remove bucket {bucket} ({type(e).__name__}: {e}); remove it by hand")
        return False


def race(setup, c1, c2, rounds, buckets):
    """Run the three modes. Every bucket created is appended to `buckets`. Returns the number of rounds in which
    both deletes succeeded and the number in which exactly one did."""
    both_total = one_total = 0
    for mode in ("off", "Enabled", "Suspended"):
        bucket = f"ism-validation-repro-{mode.lower()}-{uuid.uuid4().hex[:6]}"
        setup.create_bucket(Bucket=bucket)
        buckets.append(bucket)
        if mode != "off":
            setup.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
            if mode == "Suspended":
                setup.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Suspended"})
        both, markers_hist, statuses = 0, {}, {}
        for _ in range(rounds):
            key = f"k-{uuid.uuid4().hex[:8]}"
            etag = setup.put_object(Bucket=bucket, Key=key, Body=uuid.uuid4().bytes)["ETag"]
            barrier, out = threading.Barrier(2), [None, None]

            def go(i, c):
                barrier.wait()
                try:
                    r = c.delete_object(Bucket=bucket, Key=key, IfMatch=etag)
                    out[i] = r["ResponseMetadata"]["HTTPStatusCode"]
                except ClientError as e:
                    out[i] = e.response["ResponseMetadata"]["HTTPStatusCode"]

            ts = [threading.Thread(target=go, args=(0, c1)), threading.Thread(target=go, args=(1, c2))]
            [t.start() for t in ts]
            [t.join() for t in ts]
            statuses[tuple(sorted(out))] = statuses.get(tuple(sorted(out)), 0) + 1
            if out == [204, 204]:
                both += 1
            if mode != "off":
                v = setup.list_object_versions(Bucket=bucket, Prefix=key)
                n = sum(1 for m in v.get("DeleteMarkers", []) if m["Key"] == key)
                markers_hist[n] = markers_hist.get(n, 0) + 1
        print(f"versioning={mode:9s} rounds={rounds} both-succeeded={both} statuses={statuses}"
              + (f" delete-markers-per-key={markers_hist}" if mode != "off" else ""))
        both_total += both
        one_total += sum(n for st, n in statuses.items() if st.count(204) == 1)
    return both_total, one_total


def main():
    url, ak, sk, rounds = parse_args(default_rounds=30)
    setup, c1, c2 = client(url, ak, sk), client(url, ak, sk), client(url, ak, sk)
    if "IfMatch" not in setup.meta.service_model.operation_model("DeleteObject").input_shape.members:
        print(f"VERDICT: no verdict: boto3 {boto3.__version__} has no IfMatch parameter on DeleteObject; "
              "use a newer boto3 (tested with 1.43.62)")
        return 2
    print(f"boto3 {boto3.__version__}")
    buckets = []
    try:
        both, one = race(setup, c1, c2, rounds, buckets)
    finally:
        removed = sum(remove_bucket(setup, b) for b in buckets)
        print(f"clean-up: removed {removed} of {len(buckets)} buckets created by this run")
    total = 3 * rounds
    if both:
        print(f"VERDICT: DEFECT OBSERVED: both conditional deletes succeeded in {both} of {total} rounds (exit code 1)")
        return 1
    if rounds > 0 and one == total:
        print(f"VERDICT: defect not observed: exactly one delete succeeded in each of {total} rounds (exit code 0)")
        return 0
    print(f"VERDICT: no verdict: exactly one delete succeeded in only {one} of {total} rounds and both in none; "
          "see the statuses above (exit code 2)")
    return 2


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:  # noqa: BLE001  a failure of the test itself must not exit with 1, which means "defect"
        traceback.print_exc()
        print("VERDICT: no verdict: the test did not finish, see the error above (exit code 2)")
        sys.exit(2)
