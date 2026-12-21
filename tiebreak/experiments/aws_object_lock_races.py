"""Object Lock races on real Amazon S3, as the reference for object_lock_races.py (docs/AWS_SETUP.md).

    ISM_ALLOW_AWS=1 python3 -m tiebreak.experiments.aws_object_lock_races \
        --role-arn arn:aws:iam::<account>:role/ism-validation-oracle --profile <oracle profile> \
        --expect-account <account> --rounds 30

On one version: PutObjectLegalHold ON (hold) or PutObjectRetention GOVERNANCE (retention; the oracle role's
boundary forbids COMPLIANCE) racing DeleteObject of that VersionId without the bypass header. One at a time the
second request is refused (sequential control); a round in which both succeed is not linearizable. Over the
wide-area link the nominal gap is the gap at the client; when the requests reach S3 is not observable.

The same guards as aws_oracle.py apply, and its helpers are reused: a person must confirm at the keyboard, the role
is assumed through the CLI and its identity verified, only one new ism-validation-* bucket is created, and it is
emptied (holds removed, GOVERNANCE bypassed) and deleted in a finally block.
"""

from __future__ import annotations

import argparse
import os
import random
import shutil
import sys
import uuid

from ..core.paths import ResultFile, env_info
from ..core.race import make_client
from . import aws_oracle as ao
from .object_lock_races import _call, _until, by_gap, check_version, summarize_protect, timed_pair

KINDS = ("hold", "retention")
GAPS = (-5.0, 0.0, 5.0)


def _lock(c, kind, bucket, key, vid):
    if kind == "hold":
        return lambda: c.put_object_legal_hold(Bucket=bucket, Key=key, VersionId=vid, LegalHold={"Status": "ON"})
    return lambda: c.put_object_retention(Bucket=bucket, Key=key, VersionId=vid,
                                          Retention={"Mode": "GOVERNANCE", "RetainUntilDate": _until()})


def run(ep, c, bucket: str, rounds: int, seed: int) -> dict:
    a, b = make_client(ep, expect_continue=False), make_client(ep, expect_continue=False)
    for cl in (a, b):
        cl.head_bucket(Bucket=bucket)
    rng, out = random.Random(seed), {}
    for kind in KINDS:
        seq = {}
        for order in ("delete_then_lock", "lock_then_delete"):
            seen: dict[str, int] = {}
            for _ in range(3):
                key, data = uuid.uuid4().hex, uuid.uuid4().bytes
                vid = c.put_object(Bucket=bucket, Key=key, Body=data)["VersionId"]
                dl, lk = (lambda: b.delete_object(Bucket=bucket, Key=key, VersionId=vid)), _lock(a, kind, bucket, key, vid)
                first, second = (dl, lk) if order == "delete_then_lock" else (lk, dl)
                label = f"{_call(first)[0]} then {_call(second)[0]}; version {check_version(c, bucket, key, vid, data)}"
                seen[label] = seen.get(label, 0) + 1
            seq[order] = seen
        rows = []
        plan = [g for g in GAPS for _ in range(rounds)]
        rng.shuffle(plan)
        for gap in plan:
            key, data = uuid.uuid4().hex, uuid.uuid4().bytes
            vid = c.put_object(Bucket=bucket, Key=key, Body=data)["VersionId"]
            (lk, _), (de, _), t = timed_pair(a, b, lambda: _call(_lock(a, kind, bucket, key, vid)),
                                             lambda: _call(lambda: b.delete_object(Bucket=bucket, Key=key,
                                                                                   VersionId=vid)), gap)
            rows.append({"gap_nominal_ms": gap, "gap_ms": t["gap_ms"], "gap_err_ms": t["gap_err_ms"],
                         "latency_lock_ms": t["latency_a_ms"], "latency_delete_ms": t["latency_b_ms"],
                         "lock": lk, "delete": de, "after": check_version(c, bucket, key, vid, data)})
        out[kind] = {"sequential": seq, "rounds": rows, "summary": summarize_protect(rows),
                     "by_gap": by_gap(rows, summarize_protect)}
        s = out[kind]["summary"]
        print(f"aws {kind}: both ok {s['both_ok']}/{s['rounds']}, lock acknowledged but version gone "
              f"{s['lock_ok_version_gone']}; sequential {seq}", flush=True)
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--role-arn", required=True)
    ap.add_argument("--profile", required=True)
    ap.add_argument("--expect-account", required=True, type=ao._account_id)
    ap.add_argument("--rounds", type=int, default=30, help="rounds per nominal gap and kind")
    ap.add_argument("--seed", type=int, default=20261221)
    args = ap.parse_args()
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
    bucket = f"ism-validation-olr-{uuid.uuid4().hex[:8]}"
    summary = [f"This will create 1 bucket in {ao.REGION} with Object Lock and no default retention: {bucket}",
               f"{len(KINDS) * len(GAPS) * args.rounds} racing rounds (legal hold and GOVERNANCE retention only), "
               "then it removes the holds, deletes every version with the GOVERNANCE bypass and deletes the bucket.",
               f"Role {m.group(2)}, assumed from profile {args.profile}. Estimated cost: a few cents."]
    if not ao._confirm(args.expect_account, summary):
        print("cancelled: nothing was created or deleted", file=sys.stderr)
        return 2
    creds = ao._assume(aws_bin, args.profile, args.role_arn)
    ao._verify_identity(creds, args.expect_account, m.group(2))
    ep, c = ao._connect(creds)
    out = {"region": ao.REGION, "platform": env_info(), "identity_verified": True, "seed": args.seed}
    created: list = []
    with ResultFile("aws_object_lock_races", "aws-object-lock-races", out) as rf:
        try:
            ao._check_bucket(bucket)
            c.create_bucket(Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": ao.REGION},
                            ObjectLockEnabledForBucket=True)
            created.append(bucket)
            out["protect"] = run(ep, c, bucket, args.rounds, args.seed)
        finally:
            for bk in created:
                out.setdefault("cleanup", {})[bk] = ao.empty_and_delete(c, bk, args.expect_account)
                print(bk, "->", out["cleanup"][bk], flush=True)
            rf.save()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
