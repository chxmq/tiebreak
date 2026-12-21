"""Real AWS S3 as the reference: run the same checks against Amazon S3 that we run against the self-hosted stores.

    ISM_ALLOW_AWS=1 python -m tiebreak.experiments.aws_oracle --profile <source-profile> \\
        --expect-account <12-digit account id> --role-arn arn:aws:iam::<account id>:role/ism-validation-oracle

All three flags are required. README.md (Amazon S3 runs) explains the role and the low-privilege source profile.

Guards, all checked before anything is sent to AWS: the role must be an ism-validation-* role in --expect-account; no
AWS_ENDPOINT_URL*, AWS_CA_BUNDLE or proxy variable may be set; stdin must be a terminal; ISM_ALLOW_AWS=1 must be set;
and the person at the keyboard must type the last 4 digits of the account id. A script or agent cannot start a run.

Credentials: the AWS CLI assumes the role from --profile, with a scrubbed environment and a pinned STS endpoint. The
temporary credentials live only in this process (never printed or written). Before any S3 call, STS confirms that they
belong to that role in --expect-account. Every bucket is named ism-validation-o-<kind>-<random>, created in the project
region, uses GOVERNANCE retention only, and is emptied and deleted in a `finally` block. Cleanup touches only
ism-validation-* buckets owned by --expect-account. The account id is never written to the result file.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import shutil
import subprocess
import sys
import uuid
from typing import NoReturn

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from ..core import conformance
from ..core.delete_race import concurrent, concurrent_versionid, sequential, wrong_etag_control
from ..core.histories import run_histories
from ..core.paths import env_info, result_file
from ..core.race import Endpoint, make_client, single_client_probe
from .lost_update import run as lost_update_run

REGION = "ap-southeast-2"
S3_URL = f"https://s3.{REGION}.amazonaws.com"
STS_URL = f"https://sts.{REGION}.amazonaws.com"
SESSION_NAME = "tiebreak-oracle"
SESSION_SECONDS = 3600  # the role's MaxSessionDuration is 1 hour (README.md, Amazon S3 runs)
REFRESH_BELOW = dt.timedelta(minutes=10)  # assume the role again for cleanup if less than this is left
CLI_TIMEOUT = 120  # seconds

ACCOUNT_RE = re.compile(r"[0-9]{12}")
ROLE_ARN_RE = re.compile(r"arn:aws:iam::([0-9]{12}):role/(ism-validation-[\w+=,.@-]+)", re.ASCII)
BUCKET_RE = re.compile(r"ism-validation-[a-z0-9.-]{1,48}")
PROFILE_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.+@-]{0,127}")
# The AWS CLI child process sees only these variables. AWS_PROFILE, AWS_CONFIG_FILE, endpoint and proxy settings and
# anything else in this shell are dropped.
CLI_ENV_KEEP = ("PATH", "HOME", "LANG", "LC_ALL", "TMPDIR")
# Variables that could send requests or credentials to a host other than AWS, or let another CA vouch for that host.
# Matched in any case; every AWS_ENDPOINT_URL* variable is refused as well.
REDIRECT_VARS = {"AWS_CA_BUNDLE", "HTTPS_PROXY", "HTTP_PROXY", "ALL_PROXY"}


def _refuse(msg: str) -> NoReturn:
    print(f"refusing to run: {msg}", file=sys.stderr, flush=True)
    raise SystemExit(2)


def _printable(text: str, limit: int = 300) -> str:
    """Untrusted text (CLI or AWS error output) without control characters, so it cannot drive the terminal."""
    return re.sub(r"[\x00-\x1f\x7f-\x9f]", " ", text)[:limit]


def _code(exc: ClientError) -> str:
    return f"{exc.response['ResponseMetadata']['HTTPStatusCode']} {exc.response['Error']['Code']}"


def _account_id(value: str) -> str:
    if not ACCOUNT_RE.fullmatch(value):
        raise argparse.ArgumentTypeError("must be exactly 12 digits")
    return value


def _check_bucket(bucket) -> None:
    """The only buckets this runner may ever touch."""
    if not isinstance(bucket, str) or not BUCKET_RE.fullmatch(bucket):
        _refuse(f"{bucket!r} is not an ism-validation-* bucket name; this runner never touches any other bucket")


def _redirecting_env() -> list[str]:
    """Names (never values: a proxy URL can hold a password) of the set variables in REDIRECT_VARS or AWS_ENDPOINT_URL*."""
    return sorted(k for k in os.environ if k.upper().startswith("AWS_ENDPOINT_URL") or k.upper() in REDIRECT_VARS)


def _assume(aws_bin: str, profile: str, role_arn: str) -> dict:
    """Temporary credentials for the oracle role, from the AWS CLI (it handles `aws login` sessions natively).

    The CLI runs with the scrubbed environment CLI_ENV_KEEP, the profile is given only by --profile, and the regional
    STS endpoint is pinned, so no variable or config entry can redirect the call. The JSON output holds the secret: it
    is parsed in memory and never printed or written."""
    env = {k: os.environ[k] for k in CLI_ENV_KEEP if k in os.environ}
    cmd = [aws_bin, "sts", "assume-role", "--profile", profile, "--role-arn", role_arn,
           "--role-session-name", SESSION_NAME, "--duration-seconds", str(SESSION_SECONDS),
           "--region", REGION, "--endpoint-url", STS_URL, "--output", "json"]
    try:
        out = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=CLI_TIMEOUT)
    except subprocess.TimeoutExpired:
        raise SystemExit(f"assume-role failed: the AWS CLI did not finish within {CLI_TIMEOUT} s") from None
    if out.returncode != 0:
        lines = out.stderr.strip().splitlines()
        reason = _printable(lines[-1]) if lines else f"exit code {out.returncode}, no error text"
        raise SystemExit("assume-role failed: " + reason)
    try:
        creds = json.loads(out.stdout)["Credentials"]
        ok = all(isinstance(creds.get(k), str) and creds[k]
                 for k in ("AccessKeyId", "SecretAccessKey", "SessionToken", "Expiration"))
    except (ValueError, KeyError, TypeError, AttributeError):
        ok = False
    if not ok:
        raise SystemExit("assume-role failed: unexpected output from the AWS CLI (not shown, it may hold secrets)")
    return creds


def _verify_identity(creds: dict, account: str, role_name: str) -> None:
    """Abort unless the temporary credentials are a session of `role_name` in `account`. The check uses those
    credentials against the pinned regional STS endpoint, so it checks exactly what the S3 calls will use.
    verify=True also keeps a ca_bundle entry in ~/.aws/config from replacing the default CA certificates."""
    sts = boto3.client("sts", region_name=REGION, endpoint_url=STS_URL, verify=True,
                       aws_access_key_id=creds["AccessKeyId"], aws_secret_access_key=creds["SecretAccessKey"],
                       aws_session_token=creds["SessionToken"],
                       config=Config(retries={"total_max_attempts": 3, "mode": "standard"},
                                     connect_timeout=10, read_timeout=30))
    if sts.meta.endpoint_url != STS_URL:
        _refuse(f"the STS client did not take the pinned endpoint {STS_URL}")
    try:
        ident = sts.get_caller_identity()
    except ClientError as exc:
        _refuse(f"could not verify the assumed identity: {_printable(_code(exc))}")
    except BotoCoreError as exc:
        _refuse(f"could not verify the assumed identity: {type(exc).__name__}")
    if ident.get("Account") != account:
        _refuse("the assumed credentials belong to an account other than --expect-account")
    if ident.get("Arn") != f"arn:aws:sts::{account}:assumed-role/{role_name}/{SESSION_NAME}":
        _refuse(f"the assumed credentials are not a session of the role {role_name}")


def _connect(creds: dict):
    """Endpoint and S3 client for the temporary credentials; aborts unless the client talks to S3_URL."""
    ep = Endpoint(name="aws", url="aws", access_key=creds["AccessKeyId"], secret_key=creds["SecretAccessKey"],
                  region=REGION, session_token=creds["SessionToken"])
    c = make_client(ep)
    if c.meta.endpoint_url != S3_URL:
        _refuse(f"the S3 client does not use {S3_URL}; check ~/.aws/config for an endpoint_url entry")
    return ep, c


def _time_left(creds: dict) -> dt.timedelta | None:
    """Time until the STS session expires, or None if the CLI's Expiration value cannot be read."""
    try:
        exp = dt.datetime.fromisoformat(str(creds.get("Expiration", "")).replace("Z", "+00:00"))
    except ValueError:
        return None
    if exp.tzinfo is None:
        exp = exp.replace(tzinfo=dt.timezone.utc)
    return exp - dt.datetime.now(dt.timezone.utc)


def _client_for_cleanup(aws_bin: str, args, role_name: str, creds: dict, c):
    """The session lasts 1 hour. A long run can end close to that, and cleanup with expired credentials would leave
    GOVERNANCE-locked buckets behind. So if less than REFRESH_BELOW is left (or the expiry time cannot be read), assume
    the role again, verify the new identity, and clean up with a new client. If that fails, keep the current client:
    any bucket it cannot delete is reported as FAILED and can be removed later with --cleanup."""
    left = _time_left(creds)
    if left is not None and left >= REFRESH_BELOW:
        return c
    print("the session expires soon: assuming the role again for cleanup", flush=True)
    try:
        new = _assume(aws_bin, args.profile, args.role_arn)
        _verify_identity(new, args.expect_account, role_name)
        return _connect(new)[1]
    except (SystemExit, Exception) as exc:  # noqa: BLE001 - cleanup must still run with what we have
        print(f"could not refresh the credentials ({type(exc).__name__}); cleaning up with the current ones",
              flush=True)
        return c


def _confirm(account: str, summary: list[str]) -> bool:
    """A person at the keyboard types the last 4 digits of the account id (stdin was checked to be a terminal)."""
    print("\n".join(summary), flush=True)
    try:
        typed = input("To go ahead, type the last 4 digits of the account id (anything else cancels): ")
    except EOFError:
        return False
    return typed.strip() == account[-4:]


def _create_bucket(c, name: str, owner: str, created: list, versioning: str = "off", lock: bool = False) -> None:
    """Create a fresh bucket, failing closed. race.ensure_bucket accepts BucketAlreadyExists, which on AWS means that
    another account owns the name. Here the name is new and random, so any error, 'already exists' included, is
    raised."""
    _check_bucket(name)
    kw = {"ObjectLockEnabledForBucket": True} if lock else {}
    c.create_bucket(Bucket=name, CreateBucketConfiguration={"LocationConstraint": REGION}, **kw)
    created.append(name)  # from here on the finally block deletes it, even if the configuration below fails
    if versioning in ("enabled", "suspended"):
        c.put_bucket_versioning(Bucket=name, ExpectedBucketOwner=owner, VersioningConfiguration={"Status": "Enabled"})
    if versioning == "suspended":
        c.put_bucket_versioning(Bucket=name, ExpectedBucketOwner=owner, VersioningConfiguration={"Status": "Suspended"})
    if lock:
        c.put_object_lock_configuration(Bucket=name, ExpectedBucketOwner=owner, ObjectLockConfiguration={
            "ObjectLockEnabled": "Enabled", "Rule": {"DefaultRetention": {"Mode": "GOVERNANCE", "Days": 1}}})


def object_lock_checks(c, bucket: str) -> dict:
    """Deterministic Object Lock behaviour on a bucket with default GOVERNANCE retention of 1 day."""
    out = {}

    def put(label, **kw):
        k = f"ol-{label}-{uuid.uuid4().hex[:6]}"
        vid = c.put_object(Bucket=bucket, Key=k, Body=b"backup", **kw)["VersionId"]
        h = c.head_object(Bucket=bucket, Key=k, VersionId=vid)
        out[label] = {"mode": h.get("ObjectLockMode"), "legal_hold": h.get("ObjectLockLegalHoldStatus"),
                      "retain_until_set": h.get("ObjectLockRetainUntilDate") is not None}
        return k, vid

    k_plain, v_plain = put("plain_upload")
    put("legal_hold_OFF_header", ObjectLockLegalHoldStatus="OFF")
    put("legal_hold_ON_header", ObjectLockLegalHoldStatus="ON")
    put("explicit_GOVERNANCE_2d", ObjectLockMode="GOVERNANCE",
        ObjectLockRetainUntilDate=dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=2))

    def attempt(label, fn):
        try:
            fn()
            out[label] = "allowed"
        except ClientError as exc:
            out[label] = f"denied ({_code(exc)})"

    attempt("delete_locked_version_without_bypass", lambda: c.delete_object(Bucket=bucket, Key=k_plain, VersionId=v_plain))
    k_hold, v_hold = put("hold_then_bypass_delete_target", ObjectLockLegalHoldStatus="ON")
    attempt("delete_version_under_legal_hold_with_bypass",
            lambda: c.delete_object(Bucket=bucket, Key=k_hold, VersionId=v_hold, BypassGovernanceRetention=True))
    attempt("suspend_versioning_on_lock_bucket",
            lambda: c.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Suspended"}))
    attempt("delete_locked_version_with_bypass",
            lambda: c.delete_object(Bucket=bucket, Key=k_plain, VersionId=v_plain, BypassGovernanceRetention=True))
    return out


def empty_and_delete(c, bucket: str, owner: str) -> str:
    """Remove legal holds, delete every version (bypassing GOVERNANCE), abort uploads, delete the bucket.

    Whoever calls it: it refuses any bucket that is not ism-validation-*, and every call carries
    ExpectedBucketOwner=owner, so a bucket of the same name in another account is never changed (AWS answers 403)."""
    _check_bucket(bucket)
    if not isinstance(owner, str) or not ACCOUNT_RE.fullmatch(owner):
        _refuse("empty_and_delete needs the 12-digit account id that owns the bucket")
    own = {"Bucket": bucket, "ExpectedBucketOwner": owner}
    try:
        try:  # lock-specific calls (legal hold, bypass header) are rejected on buckets without Object Lock
            c.get_object_lock_configuration(**own)
            locked = True
        except ClientError:
            locked = False
        for up in c.list_multipart_uploads(**own).get("Uploads", []):
            c.abort_multipart_upload(**own, Key=up["Key"], UploadId=up["UploadId"])
        paginator = c.get_paginator("list_object_versions")
        for page in paginator.paginate(**own):
            for v in page.get("Versions", []) + page.get("DeleteMarkers", []):
                kw = {"BypassGovernanceRetention": True} if locked else {}
                if locked:
                    try:
                        c.put_object_legal_hold(**own, Key=v["Key"], VersionId=v["VersionId"],
                                                LegalHold={"Status": "OFF"})
                    except ClientError:
                        pass
                c.delete_object(**own, Key=v["Key"], VersionId=v["VersionId"], **kw)
        c.delete_bucket(**own)
        return "deleted"
    except ClientError as exc:
        return f"FAILED: {_code(exc)}"


def main() -> int:
    ap = argparse.ArgumentParser(description="Run the Tiebreak checks against real Amazon S3 (README.md, Amazon S3 runs).")
    ap.add_argument("--role-arn", required=True,
                    help="arn:aws:iam::<account id>:role/ism-validation-<name>, in the account of --expect-account")
    ap.add_argument("--profile", required=True,
                    help="AWS CLI profile that may only assume the oracle role (README.md, Amazon S3 runs), "
                         "not a full-access profile")
    ap.add_argument("--expect-account", required=True, type=_account_id,
                    help="12-digit id of the account that owns the role and the buckets")
    ap.add_argument("--rounds", type=int, default=15)
    ap.add_argument("--cleanup", nargs="*", help="only empty and delete these ism-validation-* buckets")
    args = ap.parse_args()

    # Guards (see README.md, Amazon S3 runs). The ones that need neither AWS nor a person come first, so they can be checked
    # offline. Nothing below reaches AWS until the typed confirmation has been given.
    m = ROLE_ARN_RE.fullmatch(args.role_arn)
    if not m:
        _refuse("--role-arn must be arn:aws:iam::<12-digit account id>:role/ism-validation-<name>")
    if m.group(1) != args.expect_account:
        _refuse("the role in --role-arn is not in the account given by --expect-account")
    role_name = m.group(2)
    if not PROFILE_RE.fullmatch(args.profile):
        _refuse("--profile must be a plain profile name (letters, digits and _ . + @ -)")
    if args.cleanup is not None and not args.cleanup:
        _refuse("--cleanup needs at least one bucket name")
    for b in args.cleanup or []:
        _check_bucket(b)
    redirect = _redirecting_env()
    if redirect:
        _refuse(f"unset {', '.join(redirect)}: it could send requests or credentials to a host other than AWS")
    # Not every S3 client in a run is ours to pin (lost_update builds its own with endpoint_url=None), so also make
    # botocore ignore any endpoint_url entry in ~/.aws/config for every client this process creates.
    os.environ["AWS_IGNORE_CONFIGURED_ENDPOINT_URLS"] = "true"
    if not sys.stdin.isatty():
        _refuse("stdin is not a terminal. A person must confirm each run at the keyboard; "
                "scripts and agents cannot start this runner")
    if os.environ.get("ISM_ALLOW_AWS") != "1":
        _refuse("set ISM_ALLOW_AWS=1 to allow calls to real AWS (this creates billable resources)")
    aws_bin = shutil.which("aws")
    if not aws_bin:
        _refuse("the AWS CLI (aws) is not on PATH")

    who = f"Role {role_name}, assumed from profile {args.profile} with {aws_bin}, 1-hour session."
    if args.cleanup is not None:
        summary = [f"This will EMPTY and DELETE these buckets in {REGION}, removing legal holds and bypassing "
                   "GOVERNANCE retention:", *(f"  {b}" for b in args.cleanup), who]
    else:
        sfx = uuid.uuid4().hex[:8]
        buckets = {k: f"ism-validation-o-{k}-{sfx}" for k in ("plain", "ver", "susp", "lock")}
        summary = [f"This will create 4 buckets in {REGION} and delete them at the end:",
                   *(f"  {b}" for b in buckets.values()),
                   "The lock bucket gets default GOVERNANCE retention of 1 day; cleanup removes it with bypass.",
                   who, "Estimated cost: a few cents."]
    if not _confirm(args.expect_account, summary):
        print("cancelled: nothing was created or deleted", file=sys.stderr)
        return 2

    creds = _assume(aws_bin, args.profile, args.role_arn)
    _verify_identity(creds, args.expect_account, role_name)
    ep, c = _connect(creds)
    if args.cleanup is not None:
        for b in args.cleanup:
            print(b, "->", empty_and_delete(c, b, args.expect_account), flush=True)
        return 0
    created, res = [], {"region": REGION, "rounds": args.rounds, "started": dt.datetime.now(dt.timezone.utc).isoformat(),
                        "platform": env_info(), "identity_verified": True}
    try:
        for kind, versioning in (("plain", "off"), ("ver", "enabled"), ("susp", "suspended")):
            _create_bucket(c, buckets[kind], args.expect_account, created, versioning=versioning)
        _create_bucket(c, buckets["lock"], args.expect_account, created, lock=True)
        print("buckets created:", ", ".join(created), flush=True)

        def section(name, fn):
            """Run one test section; a network blip on the India-Sydney path retries the section once."""
            for attempt in (1, 2):
                try:
                    res[name] = fn()
                    return res[name]
                except Exception as exc:  # noqa: BLE001
                    res.setdefault("section_errors", {})[f"{name}#{attempt}"] = f"{type(exc).__name__}: {str(exc)[:200]}"
                    print(f"   [{name}] attempt {attempt} failed: {type(exc).__name__}", flush=True)
            return None

        if section("probe_passes", lambda: single_client_probe(ep, buckets["plain"]).passes) is not None:
            print("single-client probe passes:", res["probe_passes"], flush=True)

        conf = section("conformance", lambda: conformance.checks(c, buckets["plain"], buckets["ver"]))
        if conf:
            bad = [r for r in conf if not r["ok"]]
            print(f"conformance: AWS matches our expectation in {len(conf) - len(bad)}/{len(conf)} checks", flush=True)
            for r in bad:
                print(f"   {r['id']} {r['check']}: we expected {r['expected']}, AWS returned {r['observed']}", flush=True)

        def cond_delete(kind):
            b = buckets[kind]
            cell = {"sequential": sequential(ep, b, 5), "wrong_etag": wrong_etag_control(ep, b, 3, 4)}
            for w in (2, 8):
                cell[f"concurrent_{w}"] = concurrent(ep, b, args.rounds, w)
            return cell

        for kind in ("plain", "ver", "susp"):
            cell = section(f"conditional_delete_{kind}", lambda kind=kind: cond_delete(kind))
            if cell:
                print(f"conditional delete [{kind}]: seq {cell['sequential']} | wrong-etag bad "
                      f"{cell['wrong_etag']['rounds_where_wrong_etag_delete_succeeded_or_object_lost']} | multi-success "
                      f"{ {w: cell[f'concurrent_{w}']['rounds_with_multiple_successful_deletes'] for w in (2, 8)} }"
                      f"/{args.rounds}", flush=True)

        for name, b, lst in (("versionid_ver_single", "ver", False), ("versionid_ver_list", "ver", True),
                             ("versionid_susp_null", "susp", False)):
            r = section(name, lambda b=b, lst=lst: concurrent_versionid(ep, buckets[b], args.rounds, 4, lst))
            if r:
                print(f"{name}: multi-success {r['rounds_with_multiple_successful_deletes']}/{args.rounds}", flush=True)

        for bkind, wl, via in [("ver", "create", "single"), ("ver", "create", "multipart"), ("ver", "cas", "single"),
                               ("ver", "cas", "multipart"), ("ver", "churn", "single"), ("plain", "mixed", "single")]:
            r = section(f"histories_{bkind}_{wl}_{via}",
                        lambda bkind=bkind, wl=wl, via=via: run_histories(ep, buckets[bkind], wl, via, args.rounds // 2 + 3, 4))
            if r:
                r.pop("examples", None)
                print(f"linearizability [{bkind}] {wl}/{via}: non-linearizable {r['non_linearizable_rounds']}/{r['rounds']}",
                      flush=True)

        lu = section("lost_update", lambda: lost_update_run(ep, buckets["ver"], 30, False, False))
        if lu:
            lu.pop("examples", None)
            lu.pop("checksum_examples", None)
            print(f"upload racing delete (versioned): acknowledged uploads lost {lu['acked_update_bytes_in_no_version']}/30",
                  flush=True)

        ol = section("object_lock", lambda: object_lock_checks(c, buckets["lock"]))
        if ol:
            print("object lock:", json.dumps(ol, indent=1), flush=True)
    finally:
        c = _client_for_cleanup(aws_bin, args, role_name, creds, c)
        res["cleanup"] = {b: empty_and_delete(c, b, args.expect_account) for b in created}
        print("cleanup:", res["cleanup"], flush=True)
        left = [b for b, r in res["cleanup"].items() if r != "deleted"]
        if left:
            print("buckets left behind; remove them later with the same --profile, --role-arn and --expect-account "
                  "plus --cleanup " + " ".join(left), flush=True)
        path = result_file("aws_oracle", "aws-oracle")
        # AWS error messages (kept in section_errors) can name the caller's ARN, which contains the account id.
        text = json.dumps(res, indent=1, default=str).replace(args.expect_account, "REDACTED_ACCOUNT")
        with open(path, "w") as f:
            f.write(text)
        print("saved:", path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
