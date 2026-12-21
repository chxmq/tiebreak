"""Upload racing a delete on a versioning-enabled bucket: does every acknowledged version still exist afterwards?

Each round: PUT key = v0; then client A uploads new bytes (plain PutObject) while client B deletes the key (plain
DeleteObject, which in a versioned bucket only adds a delete marker). Nothing removes a version, so the VersionId
that A was given must stay readable and return A's bytes.

A round counts as LOST only if the upload was acknowledged with a VersionId and reading that version answers
NoSuchVersion or NoSuchKey. A version that answers with other bytes counts as WRONG BYTES, also a violation. Any
other read failure (5xx, timeout, throttling, 403, a missing bucket) is counted separately as a read error, and
uploads that failed or came back without a VersionId are counted too, so that a result of "0 lost" can be told apart
from a probe that measured nothing. Rates are per CHECKED round (acknowledged upload whose version could be read or
was reported missing), not per attempted round.

Both requests are released together at the HTTP layer, or a set time apart, and the gap that was really achieved is
measured at the socket (core/timing.py). The uploader's client does not send `Expect: 100-continue`, so the upload's
body leaves in the same step as its headers and the gap means the same thing for both requests.
"""

from __future__ import annotations

import uuid

from botocore.exceptions import ClientError

from .histories import _code
from .race import make_client, safe_code
from .timing import summary, timed_pair

try:  # raised while reading a body whose bytes do not match the checksum the store returned
    from botocore.exceptions import FlexibleChecksumError
except ImportError:  # pragma: no cover
    FlexibleChecksumError = ()  # type: ignore[assignment]

CHECKED = ("present", "lost", "wrong_bytes")


def check_version(c, bucket: str, key: str, version_id: str, expected: bytes) -> str:
    """'present' | 'lost' | 'wrong_bytes' | 'read_error:<status>:<code>'."""
    try:
        body = c.get_object(Bucket=bucket, Key=key, VersionId=version_id)["Body"].read()
    except ClientError as exc:
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        code = exc.response.get("Error", {}).get("Code", "")
        if code in ("NoSuchVersion", "NoSuchKey"):
            return "lost"
        return f"read_error:{status}:{safe_code(code)}"  # includes a 404 for another reason, e.g. NoSuchBucket
    except FlexibleChecksumError:
        return "wrong_bytes"
    except Exception as exc:  # noqa: BLE001
        return f"read_error:{type(exc).__name__}"
    return "present" if body == expected else "wrong_bytes"


class LostVersionProbe:
    def __init__(self, ep, bucket: str):
        self.bucket = bucket
        self.a = make_client(ep, expect_continue=False)  # uploads
        self.b = make_client(ep, expect_continue=False)  # deletes
        self.s = make_client(ep)                         # setup and checks
        for c in (self.a, self.b, self.s):  # open the connections first, so no round pays for a TCP connect
            try:
                c.head_bucket(Bucket=bucket)
            except Exception:  # noqa: BLE001
                pass

    def round(self, gap_ms: float = 0.0) -> dict:
        """One race. gap_ms > 0 sends the delete that much after the upload; < 0 sends it first."""
        key = uuid.uuid4().hex
        try:
            self.s.put_object(Bucket=self.bucket, Key=key, Body=b"v0")
        except Exception as exc:  # noqa: BLE001
            return {"outcome": "setup_failed", "put": "not sent", "delete": "not sent", "setup": _code(exc),
                    "gap_ms": None, "gap_err_ms": None, "latency_put_ms": None, "latency_delete_ms": None}
        data = uuid.uuid4().bytes

        def put():
            try:
                r = self.a.put_object(Bucket=self.bucket, Key=key, Body=data)
                return "ok", r.get("VersionId")
            except Exception as exc:  # noqa: BLE001
                return _code(exc), None

        def delete():
            try:
                self.b.delete_object(Bucket=self.bucket, Key=key)
                return "ok"
            except Exception as exc:  # noqa: BLE001
                return _code(exc)

        (put_res, vid), del_res, t = timed_pair(self.a, self.b, put, delete, gap_ms)
        if put_res != "ok":
            outcome = "put_failed"
        elif not vid or vid == "null":
            outcome = "no_version_id"
        else:
            outcome = check_version(self.s, self.bucket, key, vid, data)
        return {"outcome": outcome, "put": put_res, "delete": del_res, "gap_ms": t["gap_ms"],
                "gap_err_ms": t["gap_err_ms"], "latency_put_ms": t["latency_a_ms"],
                "latency_delete_ms": t["latency_b_ms"]}

    def run(self, rounds: int, gap_ms: float = 0.0) -> dict:
        return self.summarize([self.round(gap_ms) for _ in range(rounds)])

    @staticmethod
    def summarize(res: list[dict]) -> dict:
        rounds = len(res)
        count = lambda pred: sum(1 for r in res if pred(r))  # noqa: E731
        codes: dict[str, int] = {}
        for r in res:
            for k in (f"put {r['put']}", f"delete {r['delete']}"):
                codes[k] = codes.get(k, 0) + 1
            if r["outcome"].startswith("read_error"):
                codes[r["outcome"]] = codes.get(r["outcome"], 0) + 1
        checked = count(lambda r: r["outcome"] in CHECKED)
        lost = count(lambda r: r["outcome"] == "lost")
        return {"rounds": rounds,
                "uploads_acknowledged": count(lambda r: r["put"] == "ok"),
                "checked": checked,
                "lost": lost,
                "wrong_bytes": count(lambda r: r["outcome"] == "wrong_bytes"),
                "lost_per_checked": (lost / checked) if checked else None,
                "read_errors": count(lambda r: r["outcome"].startswith("read_error")),
                "no_version_id": count(lambda r: r["outcome"] == "no_version_id"),
                "upload_failed": count(lambda r: r["outcome"] == "put_failed"),
                "setup_failed": count(lambda r: r["outcome"] == "setup_failed"),
                "delete_failed": count(lambda r: r["delete"] not in ("ok", "not sent")),
                "expect_100_continue": False,
                "codes": dict(sorted(codes.items())),
                "realised_gap_ms": summary([r["gap_ms"] for r in res]),
                "gap_uncertainty_ms": summary([r["gap_err_ms"] for r in res]),
                "latency_put_ms": summary([r["latency_put_ms"] for r in res]),
                "latency_delete_ms": summary([r["latency_delete_ms"] for r in res])}
