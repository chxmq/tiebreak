"""Baseline: faithful ports of the MSST-S3 tests that cover conditional writes and Object Lock.

Source: github.com/linux-kdevops/msst-s3 @ main (last push 2025-12-04), files
  tests/edge/test_put_object_conditionals.py           (6 conditional PutObject tests)
  tests/edge/test_complete_multipart_advanced_features.py (4 conditional CompleteMultipartUpload tests)
  tests/locking/test_object_locking.py                 (scenario test: retention, legal hold, bypass, extension)
Each port performs the same requests and applies the same assertions as the original (including its skips and its
accepted error codes); only the fixture plumbing is replaced. We port rather than run the suite in place because this
environment does not run third-party code; porting fidelity is a stated threat to validity.
Result per test: "pass", "fail: <reason>", or "skip: <reason>".
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

from botocore.exceptions import ClientError

from .race import Endpoint, make_client


class Skip(Exception):
    pass


def _bucket(c, tag: str, lock: bool = False) -> str:
    b = f"ism-validation-msst-{tag}-{uuid.uuid4().hex[:8]}"[:63]
    if lock:
        c.create_bucket(Bucket=b, ObjectLockEnabledForBucket=True)
    else:
        c.create_bucket(Bucket=b)
    return b


def _expect_error(fn, allowed: tuple[str, ...]) -> None:
    try:
        fn()
    except ClientError as e:
        code = e.response["Error"]["Code"]
        assert code in allowed, f"Expected {allowed}, got {code}"
        return
    raise AssertionError("DID NOT RAISE")


# ------------------------------------------------------------------ test_put_object_conditionals.py
def put_if_match_success(c):
    b = _bucket(c, "put-if-match")
    etag = c.put_object(Bucket=b, Key="my-obj", Body=b"v1")["ETag"]
    r = c.put_object(Bucket=b, Key="my-obj", Body=b"v2", IfMatch=etag)
    assert "ETag" in r and r["ETag"] != etag


def put_if_match_fails(c):
    b = _bucket(c, "put-if-match-fail")
    c.put_object(Bucket=b, Key="my-obj", Body=b"v1")
    _expect_error(lambda: c.put_object(Bucket=b, Key="my-obj", Body=b"v2", IfMatch='"incorrect-etag"'),
                  ("PreconditionFailed",))


def put_if_none_match_success(c):
    b = _bucket(c, "put-if-none-match")
    c.put_object(Bucket=b, Key="my-obj", Body=b"v1")
    r = c.put_object(Bucket=b, Key="my-obj", Body=b"v2", IfNoneMatch='"incorrect-etag"')
    assert "ETag" in r


def put_if_none_match_fails(c):
    b = _bucket(c, "put-if-none-fail")
    etag = c.put_object(Bucket=b, Key="my-obj", Body=b"v1")["ETag"]
    _expect_error(lambda: c.put_object(Bucket=b, Key="my-obj", Body=b"v2", IfNoneMatch=etag), ("PreconditionFailed",))


def put_if_match_and_if_none_match(c):
    b = _bucket(c, "put-both-cond")
    etag = c.put_object(Bucket=b, Key="my-obj", Body=b"v1")["ETag"]
    _expect_error(lambda: c.put_object(Bucket=b, Key="my-obj", Body=b"v2", IfMatch=etag, IfNoneMatch=etag),
                  ("PreconditionFailed",))


def put_conditional_on_new_object(c):
    b = _bucket(c, "put-cond-new")
    try:
        r1 = c.put_object(Bucket=b, Key="obj-1", Body=b"data", IfMatch='"any-etag"')
        assert "ETag" in r1
    except ClientError as e:
        assert e.response["Error"]["Code"] in ["PreconditionFailed", "NoSuchKey"]
    r2 = c.put_object(Bucket=b, Key="obj-2", Body=b"data", IfNoneMatch='"any-etag"')
    assert "ETag" in r2


# ------------------------------------------------------------------ test_complete_multipart_advanced_features.py
def _mpu(c, b, key):
    up = c.create_multipart_upload(Bucket=b, Key=key)["UploadId"]
    part = c.upload_part(Bucket=b, Key=key, UploadId=up, PartNumber=1, Body=b"x" * (5 * 1024 * 1024))
    return up, {"Parts": [{"ETag": part["ETag"], "PartNumber": 1}]}


def _skip_if_unsupported(e: ClientError):
    if e.response["Error"]["Code"] in ["NotImplemented", "InvalidArgument"]:
        raise Skip("If-Match/If-None-Match not supported in CompleteMultipartUpload")


def mpu_if_match_success(c):
    b = _bucket(c, "mpu-if-match-ok")
    etag = c.put_object(Bucket=b, Key="my-obj", Body=b"initial content")["ETag"]
    up, parts = _mpu(c, b, "my-obj")
    try:
        r = c.complete_multipart_upload(Bucket=b, Key="my-obj", UploadId=up, MultipartUpload=parts, IfMatch=etag)
        assert "ETag" in r
    except ClientError as e:
        _skip_if_unsupported(e)
        raise


def mpu_if_match_fail(c):
    b = _bucket(c, "mpu-if-match-fail")
    c.put_object(Bucket=b, Key="my-obj", Body=b"initial content")
    up, parts = _mpu(c, b, "my-obj")
    _expect_error(lambda: c.complete_multipart_upload(Bucket=b, Key="my-obj", UploadId=up, MultipartUpload=parts,
                                                      IfMatch='"incorrect-etag"'),
                  ("PreconditionFailed", "InvalidArgument"))


def mpu_if_none_match_success(c):
    b = _bucket(c, "mpu-if-none-match-ok")
    c.put_object(Bucket=b, Key="my-obj", Body=b"initial content")
    up, parts = _mpu(c, b, "my-obj")
    try:
        r = c.complete_multipart_upload(Bucket=b, Key="my-obj", UploadId=up, MultipartUpload=parts,
                                        IfNoneMatch='"some-other-etag"')
        assert "ETag" in r
    except ClientError as e:
        _skip_if_unsupported(e)
        raise


def mpu_if_none_match_fail(c):
    b = _bucket(c, "mpu-if-none-match-fail")
    etag = c.put_object(Bucket=b, Key="my-obj", Body=b"initial content")["ETag"]
    up, parts = _mpu(c, b, "my-obj")
    _expect_error(lambda: c.complete_multipart_upload(Bucket=b, Key="my-obj", UploadId=up, MultipartUpload=parts,
                                                      IfNoneMatch=etag),
                  ("PreconditionFailed", "InvalidArgument"))


# ------------------------------------------------------------------ tests/locking/test_object_locking.py
def object_locking(c):
    """Scenario test; returns the sub-checks the original prints as failed (its bool return is ignored by runners)."""
    b = _bucket(c, "s3-object-lock", lock=True)
    failed = []

    def locked(e):
        return "AccessDenied" in str(e) or "ObjectLocked" in str(e)

    try:  # Test 1
        c.put_object_lock_configuration(Bucket=b, ObjectLockConfiguration={
            "ObjectLockEnabled": "Enabled", "Rule": {"DefaultRetention": {"Mode": "GOVERNANCE", "Days": 30}}})
        cfg = c.get_object_lock_configuration(Bucket=b)["ObjectLockConfiguration"]
        if not (cfg["ObjectLockEnabled"] == "Enabled" and cfg["Rule"]["DefaultRetention"]["Mode"] == "GOVERNANCE"):
            failed.append("Bucket lock configuration: Mismatch")
    except Exception as e:  # noqa: BLE001
        failed.append(f"Bucket lock configuration: {e}")
    k = "governance-retention-test"  # Test 2
    until = datetime.now(timezone.utc) + timedelta(days=10)
    try:
        c.put_object(Bucket=b, Key=k, Body=b"governance retention test data", ObjectLockMode="GOVERNANCE",
                     ObjectLockRetainUntilDate=until)
        r = c.get_object_retention(Bucket=b, Key=k)["Retention"]
        if not (r["Mode"] == "GOVERNANCE" and r["RetainUntilDate"].replace(microsecond=0) == until.replace(microsecond=0)):
            failed.append("GOVERNANCE retention: Settings mismatch")
        try:
            c.delete_object(Bucket=b, Key=k)
            failed.append("GOVERNANCE protection: Delete succeeded (should fail)")
        except Exception as e:  # noqa: BLE001
            if not locked(e):
                failed.append(f"GOVERNANCE protection: Unexpected error: {e}")
        try:
            c.delete_object(Bucket=b, Key=k, BypassGovernanceRetention=True)
        except Exception as e:  # noqa: BLE001
            failed.append(f"GOVERNANCE bypass: {e}")
    except Exception as e:  # noqa: BLE001
        failed.append(f"GOVERNANCE retention: {e}")
    k = "compliance-retention-test"  # Test 3
    try:
        c.put_object(Bucket=b, Key=k, Body=b"compliance retention test data", ObjectLockMode="COMPLIANCE",
                     ObjectLockRetainUntilDate=datetime.now(timezone.utc) + timedelta(days=5))
        c.get_object_retention(Bucket=b, Key=k)
        try:
            c.delete_object(Bucket=b, Key=k, BypassGovernanceRetention=True)
            failed.append("COMPLIANCE protection: Bypass worked (should fail)")
        except Exception as e:  # noqa: BLE001
            if not locked(e):
                failed.append("COMPLIANCE protection: Unexpected error")
    except Exception as e:  # noqa: BLE001
        failed.append(f"COMPLIANCE retention: {e}")
    k = "legal-hold-test"  # Test 4
    try:
        c.put_object(Bucket=b, Key=k, Body=b"legal hold test data")
        c.put_object_legal_hold(Bucket=b, Key=k, LegalHold={"Status": "ON"})
        c.get_object_legal_hold(Bucket=b, Key=k)
        try:
            c.delete_object(Bucket=b, Key=k)
            failed.append("Legal hold protection: Delete succeeded")
        except Exception:  # noqa: BLE001
            pass
        c.put_object_legal_hold(Bucket=b, Key=k, LegalHold={"Status": "OFF"})
        if c.get_object_legal_hold(Bucket=b, Key=k)["LegalHold"]["Status"] == "OFF":
            c.delete_object(Bucket=b, Key=k)
    except Exception as e:  # noqa: BLE001
        failed.append(f"Legal hold: {e}")
    k = "combined-protection-test"  # Test 5
    try:
        c.put_object(Bucket=b, Key=k, Body=b"combined protection test", ObjectLockMode="GOVERNANCE",
                     ObjectLockRetainUntilDate=datetime.now(timezone.utc) + timedelta(minutes=1),
                     ObjectLockLegalHoldStatus="ON")
        c.get_object_retention(Bucket=b, Key=k)
        c.get_object_legal_hold(Bucket=b, Key=k)
        try:
            c.delete_object(Bucket=b, Key=k, BypassGovernanceRetention=True)
            failed.append("Combined protection: Delete succeeded")
        except Exception:  # noqa: BLE001
            pass
    except Exception as e:  # noqa: BLE001
        failed.append(f"Combined protection: {e}")
    try:  # Test 6
        c.put_object(Bucket=b, Key="invalid-past-date", Body=b"test", ObjectLockMode="GOVERNANCE",
                     ObjectLockRetainUntilDate=datetime.now(timezone.utc) - timedelta(days=1))
        failed.append("Past date retention: Should have failed")
    except Exception as e:  # noqa: BLE001
        if not ("InvalidRequest" in str(e) or "PastObjectLockRetainDate" in str(e)):
            failed.append(f"Past date retention: Wrong error: {e}")
    try:
        c.put_object(Bucket=b, Key="invalid-mode", Body=b"test", ObjectLockMode="INVALID_MODE",
                     ObjectLockRetainUntilDate=datetime.now(timezone.utc) + timedelta(days=1))
        failed.append("Invalid mode: Should have failed")
    except Exception:  # noqa: BLE001
        pass
    k = "extend-retention-test"  # Test 7
    try:
        c.put_object(Bucket=b, Key=k, Body=b"extend test", ObjectLockMode="GOVERNANCE",
                     ObjectLockRetainUntilDate=datetime.now(timezone.utc) + timedelta(days=5))
        ext = datetime.now(timezone.utc) + timedelta(days=10)
        c.put_object_retention(Bucket=b, Key=k, Retention={"Mode": "GOVERNANCE", "RetainUntilDate": ext})
        if c.get_object_retention(Bucket=b, Key=k)["Retention"]["RetainUntilDate"].replace(microsecond=0) != \
                ext.replace(microsecond=0):
            failed.append("Retention extension: Date not updated")
    except Exception as e:  # noqa: BLE001
        failed.append(f"Retention extension: {e}")
    # The original returns `len(failed) == 0`. Neither pytest nor MSST's scripts/test-runner.py (which calls
    # test_func(...) and reports PASSED unless it raises) looks at the return value, so the test PASSES as run.
    return failed


TESTS = {
    "test_put_object_if_match_success": put_if_match_success,
    "test_put_object_if_match_fails": put_if_match_fails,
    "test_put_object_if_none_match_success": put_if_none_match_success,
    "test_put_object_if_none_match_fails": put_if_none_match_fails,
    "test_put_object_if_match_and_if_none_match": put_if_match_and_if_none_match,
    "test_put_object_conditional_on_new_object": put_conditional_on_new_object,
    "test_complete_multipart_upload_if_match_success": mpu_if_match_success,
    "test_complete_multipart_upload_if_match_fail": mpu_if_match_fail,
    "test_complete_multipart_upload_if_none_match_success": mpu_if_none_match_success,
    "test_complete_multipart_upload_if_none_match_fail": mpu_if_none_match_fail,
    "test_object_locking": object_locking,
}


def run_suite(ep: Endpoint) -> dict[str, str]:
    c = make_client(ep)
    out = {}
    for name, fn in TESTS.items():
        try:
            ret = fn(c)
            out[name] = "pass" if not ret else f"pass (sub-checks it prints as failed, return value ignored): {'; '.join(ret)[:120]}"
        except Skip as e:
            out[name] = f"skip: {e}"
        except AssertionError as e:
            out[name] = f"fail: {str(e)[:160]}"
        except ClientError as e:
            out[name] = f"fail: {e.response['Error'].get('Code')} {str(e)[:120]}"
        except Exception as e:  # noqa: BLE001
            out[name] = f"fail: {type(e).__name__}: {str(e)[:120]}"
    return out
