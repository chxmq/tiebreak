"""Single-client conformance checks for conditional operations, with the outcome AWS documents for each.

Sources (AWS S3 user guide, retrieved 2026-11-13): conditional-writes.html (PutObject, CompleteMultipartUpload and
CopyObject accept If-None-Match:* and If-Match; failed precondition -> 412; If-Match with no current version or a
delete-marker current version -> 404; If-None-Match succeeds when the current version is a delete marker) and
conditional-deletes.html (DeleteObject/DeleteObjects accept If-Match <etag> or *; mismatch -> 412; DeleteObjects
reports per-object <Error>). Each check returns (expected, observed, ok).
"""

from __future__ import annotations

import uuid

from botocore.exceptions import ClientError

from .race import Endpoint, make_client


def _st(fn, *a, **kw) -> str:
    try:
        r = fn(*a, **kw)
        return str(r.get("ResponseMetadata", {}).get("HTTPStatusCode", 200))
    except ClientError as e:
        return str(e.response.get("ResponseMetadata", {}).get("HTTPStatusCode"))


def _exists(c, b, k) -> bool:
    try:
        c.head_object(Bucket=b, Key=k)
        return True
    except ClientError:
        return False


def _body(c, b, k):
    try:
        return c.get_object(Bucket=b, Key=k)["Body"].read()
    except ClientError:
        return None


def _mpu(c, b, k, body=b"mpu-body", **kw):
    up = c.create_multipart_upload(Bucket=b, Key=k)["UploadId"]
    p = c.upload_part(Bucket=b, Key=k, UploadId=up, PartNumber=1, Body=body)
    return _st(c.complete_multipart_upload, Bucket=b, Key=k, UploadId=up,
               MultipartUpload={"Parts": [{"ETag": p["ETag"], "PartNumber": 1}]}, **kw)


def checks(c, plain: str, versioned: str) -> list[dict]:
    out = []

    def rec(cid, desc, expected, observed, extra_ok=True):
        out.append({"id": cid, "check": desc, "expected": expected, "observed": observed,
                    "side_effect_ok": extra_ok, "ok": observed == expected and extra_ok})

    k = lambda: f"cf-{uuid.uuid4().hex[:10]}"  # noqa: E731
    # ---- PutObject / CompleteMultipartUpload If-Match on missing key -> 404
    key = k()
    rec("C1", "PutObject If-Match on missing key", "404", _st(c.put_object, Bucket=plain, Key=key, Body=b"x", IfMatch='"0"'),
        not _exists(c, plain, key))
    key = k()
    rec("C2", "CompleteMultipartUpload If-Match on missing key", "404", _mpu(c, plain, key, IfMatch='"0"'),
        not _exists(c, plain, key))
    # ---- versioned: delete-marker current version
    key = k()
    c.put_object(Bucket=versioned, Key=key, Body=b"v1")
    etag = c.head_object(Bucket=versioned, Key=key)["ETag"]
    c.delete_object(Bucket=versioned, Key=key)
    rec("C3", "PutObject If-Match(old etag) when current version is a delete marker", "404",
        _st(c.put_object, Bucket=versioned, Key=key, Body=b"v2", IfMatch=etag), not _exists(c, versioned, key))
    rec("C4", "PutObject If-None-Match:* when current version is a delete marker", "200",
        _st(c.put_object, Bucket=versioned, Key=key, Body=b"v3", IfNoneMatch="*"))
    key = k()
    c.put_object(Bucket=versioned, Key=key, Body=b"v1")
    c.delete_object(Bucket=versioned, Key=key)
    rec("C5", "CompleteMultipartUpload If-None-Match:* when current version is a delete marker", "200",
        _mpu(c, versioned, key, IfNoneMatch="*"))
    # ---- CopyObject destination conditions
    src = k()
    c.put_object(Bucket=plain, Key=src, Body=b"source")
    dst = k()
    c.put_object(Bucket=plain, Key=dst, Body=b"dest-original")
    dst_etag = c.head_object(Bucket=plain, Key=dst)["ETag"]
    cs = {"Bucket": plain, "Key": src}
    rec("C6", "CopyObject If-None-Match:* onto existing destination", "412",
        _st(c.copy_object, Bucket=plain, Key=dst, CopySource=cs, IfNoneMatch="*"),
        _body(c, plain, dst) == b"dest-original")
    rec("C7", "CopyObject If-Match(wrong etag) onto existing destination", "412",
        _st(c.copy_object, Bucket=plain, Key=dst, CopySource=cs, IfMatch='"00000000000000000000000000000000"'),
        _body(c, plain, dst) == b"dest-original")
    rec("C8", "CopyObject If-Match(current etag) onto existing destination", "200",
        _st(c.copy_object, Bucket=plain, Key=dst, CopySource=cs, IfMatch=dst_etag), _body(c, plain, dst) == b"source")
    newdst = k()
    rec("C9", "CopyObject If-Match onto missing destination", "404",
        _st(c.copy_object, Bucket=plain, Key=newdst, CopySource=cs, IfMatch='"0"'), not _exists(c, plain, newdst))
    # ---- conditional deletes
    key = k()
    c.put_object(Bucket=plain, Key=key, Body=b"keep-me")
    etag = c.head_object(Bucket=plain, Key=key)["ETag"]
    rec("C10", "DeleteObject If-Match(wrong etag)", "412",
        _st(c.delete_object, Bucket=plain, Key=key, IfMatch='"00000000000000000000000000000000"'),
        _exists(c, plain, key))
    rec("C11", "DeleteObject If-Match(current etag)", "204",
        _st(c.delete_object, Bucket=plain, Key=key, IfMatch=etag), not _exists(c, plain, key))
    key = k()
    c.put_object(Bucket=versioned, Key=key, Body=b"x")
    c.delete_object(Bucket=versioned, Key=key)
    # The user guide says 412 here; real AWS S3 (ap-southeast-2, 2026-11-14) answers 404, so the oracle wins.
    rec("C12", "DeleteObject If-Match:* when current version is a delete marker", "404",
        _st(c.delete_object, Bucket=versioned, Key=key, IfMatch="*"))
    key = k()
    c.put_object(Bucket=plain, Key=key, Body=b"keep-me-too")
    try:
        r = c.delete_objects(Bucket=plain, Delete={"Objects": [{"Key": key, "ETag": '"00000000000000000000000000000000"'}]})
        observed = "error-element" if r.get("Errors") else ("deleted-element" if r.get("Deleted") else "empty")
    except ClientError as e:
        observed = f"request-error:{e.response['Error'].get('Code')}"
    rec("C13", "DeleteObjects with mismatched per-object ETag", "error-element", observed, _exists(c, plain, key))
    # ---- CompleteMultipartUpload If-None-Match:* when the object already exists -> 412
    key = k()
    c.put_object(Bucket=plain, Key=key, Body=b"existing")
    rec("C14", "CompleteMultipartUpload If-None-Match:* onto existing object", "412",
        _mpu(c, plain, key, IfNoneMatch="*"), _body(c, plain, key) == b"existing")
    return out


def run(ep: Endpoint, prefix: str) -> list[dict]:
    c = make_client(ep)
    plain, versioned = f"{prefix}-plain"[:63], f"{prefix}-ver"[:63]
    for b in (plain, versioned):
        try:
            c.create_bucket(Bucket=b)
        except ClientError:
            pass
    vstat = "ok"
    try:
        c.put_bucket_versioning(Bucket=versioned, VersioningConfiguration={"Status": "Enabled"})
    except ClientError as e:
        vstat = e.response["Error"].get("Code")
    res = checks(c, plain, versioned)
    for r in res:
        r["versioning_setup"] = vstat
    return res
