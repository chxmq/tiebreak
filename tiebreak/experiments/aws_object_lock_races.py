"""Object Lock races on real Amazon S3, as the reference for object_lock_races.py (README.md, Amazon S3 runs).

    ISM_ALLOW_AWS=1 python3 -m tiebreak.experiments.aws_object_lock_races --tag trial1 \
        --role-arn arn:aws:iam::<account>:role/ism-validation-oracle --profile <oracle profile> \
        --expect-account <account>

On one version: PutObjectLegalHold ON (hold) or PutObjectRetention GOVERNANCE (retention; the oracle role's boundary
forbids COMPLIANCE) racing DeleteObject of that VersionId without the bypass header. One at a time the second request
is refused (sequential controls, at the start and at the end of a run); a round in which both succeed and the version
is gone is not linearizable. Both lock kinds and every nominal gap are interleaved in one shuffled plan, so drift
during a run affects them alike. The gaps run from the delete sent 1 s before the lock to 1 s after it, past the
lock's answer, so the run also shows when the race closes. Over the wide-area link the nominal gap is the gap at the
client; when the requests reach S3 is not observable.

Every request's status, request id, host id and date are recorded, so the rounds can be found in AWS's logs. Before
cleanup, every round is checked again: the version is read and listed, and where it survived, its legal hold or
retention is read back. A trial is one invocation: a fresh bucket and a fresh role session; repeat with --tag.

The same guards as aws_oracle.py apply, and its helpers are reused: a person must confirm at the keyboard, the role
is assumed through the CLI and its identity verified, only one new ism-validation-* bucket is created, and it is
emptied (holds removed, GOVERNANCE bypassed) and deleted in a finally block.
"""

from __future__ import annotations

import argparse
import os
import random
import re
import shutil
import sys
import time
import uuid

from botocore.exceptions import ClientError

from ..core.paths import ResultFile, env_info
from ..core.race import classify, make_client
from . import aws_oracle as ao
from .object_lock_races import _until, by_gap, check_version, summarize_protect, timed_pair

KINDS = ("hold", "retention")
GAPS = (-1000.0, -50.0, -20.0, -10.0, -5.0, 0.0, 5.0, 10.0, 20.0, 50.0, 100.0, 200.0, 1000.0)
REGIONS = ("ap-southeast-2", "ap-south-1")  # the oracle role must allow the region (aws:RequestedRegion)
TAG_RE = re.compile(r"[a-z0-9-]{1,32}")


def _meta(md: dict) -> dict:
    return {"status": md.get("HTTPStatusCode"), "request_id": md.get("RequestId"), "host_id": md.get("HostId"),
            "date": (md.get("HTTPHeaders") or {}).get("date")}


def _call(fn) -> tuple[str, dict]:
    """('ok' or the classified error, the response metadata AWS needs to find the request)."""
    try:
        return "ok", _meta(fn()["ResponseMetadata"])
    except ClientError as exc:
        return classify(exc), _meta(exc.response.get("ResponseMetadata") or {})
    except Exception as exc:  # noqa: BLE001
        return classify(exc), {}


def _lock(c, kind, bucket, key, vid):
    if kind == "hold":
        return lambda: c.put_object_legal_hold(Bucket=bucket, Key=key, VersionId=vid, LegalHold={"Status": "ON"})
    return lambda: c.put_object_retention(Bucket=bucket, Key=key, VersionId=vid,
                                          Retention={"Mode": "GOVERNANCE", "RetainUntilDate": _until()})


def _protection(c, kind, bucket, key, vid) -> str:
    """What protection the surviving version carries now: 'ON'/'OFF', a retention mode, or an error label."""
    try:
        if kind == "hold":
            return c.get_object_legal_hold(Bucket=bucket, Key=key, VersionId=vid)["LegalHold"]["Status"]
        return c.get_object_retention(Bucket=bucket, Key=key, VersionId=vid)["Retention"]["Mode"]
    except Exception as exc:  # noqa: BLE001
        return classify(exc)


def sequential(c, a, b, bucket: str, n: int) -> dict:
    """Each order, one request at a time: the second must be refused and the version's fate must follow."""
    out = {}
    for kind in KINDS:
        for order in ("delete_then_lock", "lock_then_delete"):
            seen: dict[str, int] = {}
            for _ in range(n):
                key, data = uuid.uuid4().hex, uuid.uuid4().bytes
                vid = c.put_object(Bucket=bucket, Key=key, Body=data)["VersionId"]
                dl = lambda: b.delete_object(Bucket=bucket, Key=key, VersionId=vid)  # noqa: E731
                lk = _lock(a, kind, bucket, key, vid)
                first, second = (dl, lk) if order == "delete_then_lock" else (lk, dl)
                label = f"{_call(first)[0]} then {_call(second)[0]}; version {check_version(c, bucket, key, vid, data)}"
                seen[label] = seen.get(label, 0) + 1
            out[f"{kind}:{order}"] = seen
    return out


def run(ep, c, bucket: str, rounds: int, seed: int, gaps=GAPS, n_seq: int = 5) -> dict:
    a, b = make_client(ep, expect_continue=False), make_client(ep, expect_continue=False)
    for cl in (a, b):
        cl.head_bucket(Bucket=bucket)
    out = {"sequential_start": sequential(c, a, b, bucket, n_seq)}
    plan = [(kind, g) for kind in KINDS for g in gaps for _ in range(rounds)]
    random.Random(seed).shuffle(plan)
    rows, payload = [], {}
    for i, (kind, gap) in enumerate(plan):
        key, data = uuid.uuid4().hex, uuid.uuid4().bytes
        payload[key] = data
        vid = c.put_object(Bucket=bucket, Key=key, Body=data)["VersionId"]
        (lk, lmeta), (de, dmeta), t = timed_pair(a, b, lambda: _call(_lock(a, kind, bucket, key, vid)),
                                                 lambda: _call(lambda: b.delete_object(Bucket=bucket, Key=key,
                                                                                       VersionId=vid)), gap)
        rows.append({"i": i, "kind": kind, "key": key, "version_id": vid, "gap_nominal_ms": gap, "gap_ms": t["gap_ms"],
                     "gap_err_ms": t["gap_err_ms"], "latency_lock_ms": t["latency_a_ms"],
                     "latency_delete_ms": t["latency_b_ms"], "lock": lk, "delete": de, "lock_meta": lmeta,
                     "delete_meta": dmeta, "after": check_version(c, bucket, key, vid, data), "t": time.time()})
        if (i + 1) % 50 == 0:
            print(f"  {i + 1}/{len(plan)} rounds", flush=True)
    out["sequential_end"] = sequential(c, a, b, bucket, n_seq)
    # minutes later, before cleanup: is every version where the first read put it, and is a survivor protected?
    for r in rows:
        r["late_after"] = check_version(c, bucket, r["key"], r["version_id"], payload[r["key"]])
        listed = c.list_object_versions(Bucket=bucket, Prefix=r["key"])
        r["late_listed"] = {"versions": len([v for v in listed.get("Versions", []) if v["Key"] == r["key"]]),
                            "delete_markers": len([m for m in listed.get("DeleteMarkers", []) if m["Key"] == r["key"]])}
        if r["late_after"] == "present":
            r["late_protection"] = _protection(c, r["kind"], bucket, r["key"], r["version_id"])
        r["late_delay_s"] = round(time.time() - r.pop("t"), 1)
    for kind in KINDS:
        kr = [r for r in rows if r["kind"] == kind]
        out[kind] = {"summary": summarize_protect(kr), "by_gap": by_gap(kr, summarize_protect),
                     "late_changed": sum(r["late_after"] != r["after"] for r in kr)}
        s = out[kind]["summary"]
        print(f"aws {kind}: both ok {s['both_ok']}/{s['rounds']}, lock acknowledged but version gone "
              f"{s['lock_ok_version_gone']}; changed on the late check: {out[kind]['late_changed']}", flush=True)
    out["rounds"] = rows
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--role-arn", required=True)
    ap.add_argument("--profile", required=True)
    ap.add_argument("--expect-account", required=True, type=ao._account_id)
    ap.add_argument("--tag", required=True, help="trial name, e.g. trial1 (lowercase letters, digits, hyphens)")
    ap.add_argument("--region", default=REGIONS[0], choices=REGIONS)
    ap.add_argument("--rounds", type=int, default=8, help="rounds per lock kind and nominal gap")
    ap.add_argument("--seed", type=int, default=None, help="plan shuffle seed (default: from the tag)")
    args = ap.parse_args()
    if not TAG_RE.fullmatch(args.tag):
        ao._refuse("--tag must be 1 to 32 lowercase letters, digits or hyphens")
    m = ao.ROLE_ARN_RE.fullmatch(args.role_arn)
    if not m or m.group(1) != args.expect_account:
        ao._refuse("--role-arn must be arn:aws:iam::<--expect-account>:role/ism-validation-<name>")
    if not ao.PROFILE_RE.fullmatch(args.profile):
        ao._refuse("--profile must be a plain profile name")
    if ao._redirecting_env():
        ao._refuse(f"unset {', '.join(ao._redirecting_env())}")
    os.environ["AWS_IGNORE_CONFIGURED_ENDPOINT_URLS"] = "true"
    if not sys.stdin.isatty():
        ao._refuse("stdin is not a terminal: a person must confirm each run at the keyboard")
    if os.environ.get("ISM_ALLOW_AWS") != "1":
        ao._refuse("set ISM_ALLOW_AWS=1 to allow calls to real AWS (this creates billable resources)")
    aws_bin = shutil.which("aws") or ao._refuse("the AWS CLI (aws) is not on PATH")
    # aws_oracle's helpers read these at call time
    ao.REGION, ao.S3_URL, ao.STS_URL = (args.region, f"https://s3.{args.region}.amazonaws.com",
                                         f"https://sts.{args.region}.amazonaws.com")
    seed = args.seed if args.seed is not None else int.from_bytes(args.tag.encode()[:8].ljust(8, b"\0"), "big")
    bucket = f"ism-validation-olr-{uuid.uuid4().hex[:8]}"
    n = len(KINDS) * len(GAPS) * args.rounds
    summary = [f"This will create 1 bucket in {ao.REGION} with Object Lock and no default retention: {bucket}",
               f"{n} racing rounds (legal hold and GOVERNANCE retention, interleaved) and {4 * 2 * 5} sequential "
               "control rounds, then a late check of every round; then it removes the holds, deletes every version "
               "with the GOVERNANCE bypass and deletes the bucket. About 10 to 15 minutes.",
               f"Role {m.group(2)}, assumed from profile {args.profile}. Estimated cost: a few cents."]
    if not ao._confirm(args.expect_account, summary):
        print("cancelled: nothing was created or deleted", file=sys.stderr)
        return 2
    creds = ao._assume(aws_bin, args.profile, args.role_arn)
    ao._verify_identity(creds, args.expect_account, m.group(2))
    ep, c = ao._connect(creds)
    out = {"region": ao.REGION, "tag": args.tag, "platform": env_info(), "identity_verified": True, "seed": seed,
           "gaps_ms": list(GAPS), "rounds_per_cell": args.rounds}
    created: list = []
    with ResultFile("aws_object_lock_races", f"aws-object-lock-races-{ao.REGION}-{args.tag}", out) as rf:
        try:
            ao._check_bucket(bucket)
            c.create_bucket(Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": ao.REGION},
                            ObjectLockEnabledForBucket=True)
            created.append(bucket)
            out["protect"] = run(ep, c, bucket, args.rounds, seed)
        finally:
            c = ao._client_for_cleanup(aws_bin, args, m.group(2), creds, c)
            for bk in created:
                out.setdefault("cleanup", {})[bk] = ao.empty_and_delete(c, bk, args.expect_account)
                print(bk, "->", out["cleanup"][bk], flush=True)
            rf.save()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
