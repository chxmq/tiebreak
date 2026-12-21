#!/usr/bin/env python3
"""Standalone reproduction (boto3 only): in a versioning-enabled bucket, a PutObject that races a DeleteObject of the
same key is acknowledged with a VersionId that afterwards does not exist.

Usage:
    export S3_ACCESS_KEY=<access key> S3_SECRET_KEY=<secret key>
    python3 repro/versity_2200_lost_version.py http://127.0.0.1:7070 [rounds] [--i-own-this-endpoint]

The keys come from the environment, not the command line, where ps and shell history would show them. For a real
secret, `read -rs S3_SECRET_KEY && export S3_SECRET_KEY` keeps it out of shell history. The script creates a bucket
and races writes against deletes, so it refuses an endpoint that is not on this machine (127.0.0.1, ::1, localhost)
unless --i-own-this-endpoint is given. Only point it at a store you run yourself.

Each round: PUT key=v0; then, released by a barrier, client A PUTs new bytes (plain PutObject) while client B DELETEs
the key (plain DeleteObject, which adds a delete marker). After both return, GET ?versionId=<the VersionId A was
given>. In a versioned bucket nothing removed that version, so it must be readable and return A's bytes.

The last line of output is a verdict, and the exit code repeats it:
    0  defect not observed: every acknowledged upload was readable afterwards under its VersionId, with its bytes
    1  DEFECT OBSERVED: at least one acknowledged upload could not be read back, or returned other bytes
    2  no verdict: bad arguments, refused endpoint, a failed request, or no upload was answered with a VersionId
Versity Gateway 1.11.0 on macOS gives exit code 1: it lost 18, 11 and 6 of 100 uploads in three runs on 2026-12-02.
The race depends on timing, so exit code 0 does not show that a store is free of the defect: on Linux our harness
lost uploads on the same store only when the delete followed the upload by 0.5 to 2.3 ms, and none of 250 when it
released both requests together. Before it exits, the script removes the bucket it created, with every version and
delete marker in it.

Tested with boto3 1.43.62 on Python 3.12.13.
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
    ap.add_argument("url", help="S3 endpoint, for example http://127.0.0.1:7070")
    ap.add_argument("rounds", nargs="?", type=int, default=default_rounds)
    ap.add_argument("--i-own-this-endpoint", action="store_true",
                    help="allow an endpoint that is not on this machine (only one that you run yourself)")
    args = ap.parse_args()
    parsed = urlparse(args.url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        ap.error("the endpoint must be a full URL such as http://127.0.0.1:7070")  # ap.error exits with code 2
    if not is_loopback(parsed.hostname) and not args.i_own_this_endpoint:
        ap.error(f"refusing {parsed.hostname!r}: this script only talks to a store on this machine. "
                 "If you run that endpoint yourself, add --i-own-this-endpoint")
    ak, sk = os.environ.get("S3_ACCESS_KEY"), os.environ.get("S3_SECRET_KEY")
    if not ak or not sk:
        ap.error("set S3_ACCESS_KEY and S3_SECRET_KEY in the environment "
                 "(keys on the command line show up in ps and in shell history)")
    return args.url, ak, sk, args.rounds


def remove_bucket(c, bucket):
    """Delete every version and delete marker in the bucket that this script created, then the bucket."""
    try:
        for _ in range(5):  # list again after each pass: after a lost upload, Versity 1.11.0 lists a version under
            # an id that it then refuses (InvalidArgument), and under another id in the next listing
            entries = [v for page in c.get_paginator("list_object_versions").paginate(Bucket=bucket)
                       for v in page.get("Versions", []) + page.get("DeleteMarkers", [])]
            if not entries:
                break
            for v in entries:
                try:
                    c.delete_object(Bucket=bucket, Key=v["Key"], VersionId=v["VersionId"])
                except ClientError:
                    pass  # listed again, and tried again, in the next pass
        c.delete_bucket(Bucket=bucket)
        print(f"clean-up: removed bucket {bucket}")
    except Exception as e:  # noqa: BLE001  a failed clean-up must not replace the verdict
        print(f"clean-up: could not remove bucket {bucket} ({type(e).__name__}: {e}); remove it by hand")


def race(setup, a, b, bucket, rounds):
    """Run the rounds. Returns the number of uploads acknowledged with a VersionId, of those that could not be read
    back, and of those that returned other bytes."""
    lost, wrong, acked = 0, 0, 0
    for _ in range(rounds):
        key = uuid.uuid4().hex
        setup.put_object(Bucket=bucket, Key=key, Body=b"v0")
        data = uuid.uuid4().hex.encode()
        barrier, res = threading.Barrier(2), {}

        def put():
            barrier.wait()
            try:
                res["put"] = a.put_object(Bucket=bucket, Key=key, Body=data).get("VersionId")
            except ClientError as e:
                res["put"] = None
                res["put_err"] = e.response["Error"]["Code"]

        def delete():
            barrier.wait()
            b.delete_object(Bucket=bucket, Key=key)

        threads = [threading.Thread(target=put), threading.Thread(target=delete)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        vid = res.get("put")
        if not vid:
            continue
        acked += 1
        try:
            body = setup.get_object(Bucket=bucket, Key=key, VersionId=vid)["Body"].read()
            wrong += body != data
        except ClientError as e:
            lost += 1
            if lost <= 3:
                print(f"  lost: PUT returned VersionId {vid}; GET of that version -> "
                      f"{e.response['ResponseMetadata']['HTTPStatusCode']} {e.response['Error']['Code']}")
    print(f"acknowledged PUTs: {acked}/{rounds}; version missing afterwards: {lost}; wrong bytes: {wrong}")
    return acked, lost, wrong


def main():
    url, ak, sk, rounds = parse_args(default_rounds=100)
    setup, a, b = client(url, ak, sk), client(url, ak, sk), client(url, ak, sk)
    print(f"boto3 {boto3.__version__}")
    bucket = f"lost-put-{uuid.uuid4().hex[:8]}"
    setup.create_bucket(Bucket=bucket)
    try:
        setup.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
        acked, lost, wrong = race(setup, a, b, bucket, rounds)
    finally:
        remove_bucket(setup, bucket)
    if lost or wrong:
        print(f"VERDICT: DEFECT OBSERVED: of {acked} acknowledged uploads, {lost} could not be read back and {wrong} "
              "returned other bytes (exit code 1)")
        return 1
    if acked == 0:
        print("VERDICT: no verdict: no upload was answered with a VersionId; does the store support versioning? "
              "(exit code 2)")
        return 2
    print(f"VERDICT: defect not observed: all {acked} acknowledged uploads were readable afterwards (exit code 0). "
          "The race depends on timing; this does not show that the defect is absent")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:  # noqa: BLE001  a failure of the test itself must not exit with 1, which means "defect"
        traceback.print_exc()
        print("VERDICT: no verdict: the test did not finish, see the error above (exit code 2)")
        sys.exit(2)
