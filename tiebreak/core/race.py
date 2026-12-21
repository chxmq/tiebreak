"""Single-client probe (E1) and concurrent race harness (E2/E3) for S3 conditional writes.

Outcomes per writer: "win" (HTTP 200), "lose" (412 PreconditionFailed), "conflict" (409 ConditionalRequestConflict;
a legal 'retry' answer on AWS), "error" (anything else). Retries are disabled so a retry can never mask a race.

The racing requests are released together at the HTTP layer, after they have been built and signed (core/timing.py),
and every round records how far apart they were really sent.
"""

from __future__ import annotations

import os
import re
import uuid
from dataclasses import dataclass, field
from urllib.parse import urlparse

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from .timing import instrument, release, summary

LOOPBACK = ("127.0.0.1", "localhost", "::1")


@dataclass
class Endpoint:
    name: str
    url: str
    access_key: str = "ismtest"
    secret_key: str = field(default="ismtest-secret", repr=False)  # never shown by repr(), logs or tracebacks
    region: str = "us-east-1"
    session_token: str | None = field(default=None, repr=False)  # temporary credentials (real AWS only)

    @property
    def is_aws(self) -> bool:
        return self.url == "aws"


def make_client(ep: Endpoint, expect_continue: bool = True):
    """An S3 client for one endpoint, with the send hook of core/timing.py attached (client._ib).

    Two guards: a store endpoint must be on this machine unless TIEBREAK_ALLOW_REMOTE names its host, and for real
    AWS the endpoint is given explicitly, because with endpoint_url=None botocore would follow an AWS_ENDPOINT_URL
    variable and send the signed requests to whatever host it names."""
    if ep.is_aws:
        url = f"https://s3.{ep.region}.amazonaws.com"
    else:
        url = ep.url
        host = urlparse(url).hostname
        if host not in LOOPBACK and os.environ.get("TIEBREAK_ALLOW_REMOTE") != host:
            raise ValueError(f"refusing to talk to {host}: Tiebreak only tests stores on this machine. To test an "
                             f"endpoint that you own, set TIEBREAK_ALLOW_REMOTE={host}")
    c = boto3.client(
        "s3",
        endpoint_url=url,
        aws_access_key_id=ep.access_key,
        aws_secret_access_key=ep.secret_key,
        aws_session_token=ep.session_token,
        region_name=ep.region,
        config=Config(
            signature_version="s3v4",
            # total_max_attempts=1: exactly one attempt. botocore's "max_attempts" counts RETRIES, so the earlier
            # setting max_attempts=1 allowed one retry on connection errors, 5xx, throttling and read timeouts.
            retries={"total_max_attempts": 1, "mode": "standard"},
            connect_timeout=5,
            read_timeout=20,
            s3={"addressing_style": "virtual" if ep.is_aws else "path"},
        ),
    )
    if c.meta.endpoint_url != url:
        raise RuntimeError("the S3 client did not take the endpoint it was given")
    if ep.is_aws and ep.region != "us-east-1":
        def _location(params, **_):  # buckets outside us-east-1 need an explicit LocationConstraint
            params.setdefault("CreateBucketConfiguration", {"LocationConstraint": ep.region})
        c.meta.events.register("before-parameter-build.s3.CreateBucket", _location)
    instrument(c, expect_continue)
    return c


def safe_code(code) -> str:
    """An error code as sent by the store, reduced to the characters real S3 codes use. The store chooses this text,
    and it ends up in result files, console output and lab notes, so nothing free-form is let through."""
    return re.sub(r"[^A-Za-z0-9._-]", "", str(code or ""))[:48]


def classify(exc: Exception | None) -> str:
    if exc is None:
        return "win"
    if isinstance(exc, ClientError):
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        code = exc.response.get("Error", {}).get("Code", "")
        if status == 412 or code == "PreconditionFailed":
            return "lose"
        if status == 409 or code == "ConditionalRequestConflict":
            return "conflict"
        return f"error:{status}:{safe_code(code)}"
    return f"error:{type(exc).__name__}"


def ensure_bucket(ep: Endpoint, bucket: str) -> None:
    c = make_client(ep)
    try:
        c.create_bucket(Bucket=bucket)
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        # BucketAlreadyExists means somebody else owns the name. On a local store with one account that is our own
        # bucket; on real AWS it would be a stranger's, so there it is an error.
        if code == "BucketAlreadyOwnedByYou" or (code == "BucketAlreadyExists" and not ep.is_aws):
            return
        raise


def make_bucket(ep, name: str, versioning: str) -> str:
    ensure_bucket(ep, name)
    c = make_client(ep)
    try:
        if versioning in ("enabled", "suspended"):
            c.put_bucket_versioning(Bucket=name, VersioningConfiguration={"Status": "Enabled"})
        if versioning == "suspended":
            c.put_bucket_versioning(Bucket=name, VersioningConfiguration={"Status": "Suspended"})
        got = c.get_bucket_versioning(Bucket=name).get("Status", "off")
    except ClientError as exc:
        got = f"error:{safe_code(exc.response.get('Error', {}).get('Code'))}"
    return got


# ---------------------------------------------------------------- E1: single-client probe
@dataclass
class ProbeResult:
    if_none_match_second_put: str  # expected "lose"
    if_match_wrong_etag: str  # expected "lose"
    if_match_right_etag: str  # expected "win"

    @property
    def passes(self) -> bool:
        return (self.if_none_match_second_put, self.if_match_wrong_etag, self.if_match_right_etag) == ("lose", "lose", "win")


def single_client_probe(ep: Endpoint, bucket: str) -> ProbeResult:
    """The 'write twice, expect 412' smoke test most people (and tools) use."""
    c = make_client(ep)
    key = f"probe-{uuid.uuid4().hex}"
    c.put_object(Bucket=bucket, Key=key, Body=b"first", IfNoneMatch="*")
    try:
        c.put_object(Bucket=bucket, Key=key, Body=b"second", IfNoneMatch="*")
        second = "win"
    except Exception as exc:  # noqa: BLE001
        second = classify(exc)
    etag = c.head_object(Bucket=bucket, Key=key)["ETag"]
    try:
        c.put_object(Bucket=bucket, Key=key, Body=b"x", IfMatch='"00000000000000000000000000000000"')
        wrong = "win"
    except Exception as exc:  # noqa: BLE001
        wrong = classify(exc)
    try:
        c.put_object(Bucket=bucket, Key=key, Body=b"y", IfMatch=etag)
        right = "win"
    except Exception as exc:  # noqa: BLE001
        right = classify(exc)
    return ProbeResult(second, wrong, right)


# ---------------------------------------------------------------- E2: concurrent create race
@dataclass
class RoundResult:
    key: str
    outcomes: list[str]
    final_body: bytes | None
    winners: list[int] = field(default_factory=list)
    spread_ms: float | None = None  # time between the first and the last racing request being sent
    late_sends: int = 0  # racing requests sent only after another one had already been answered

    @property
    def n_wins(self) -> int:
        return len(self.winners)

    @property
    def violation(self) -> str | None:
        if self.n_wins >= 2:
            return "multiple_winners"
        if self.n_wins == 1 and self.final_body != f"writer-{self.winners[0]}".encode():
            return "winner_not_persisted"
        return None


def create_race(ep: Endpoint, bucket: str, rounds: int, writers: int = 8) -> list[RoundResult]:
    """`writers` clients race If-None-Match:* PUTs on the same fresh key; exactly one must win."""
    clients = [make_client(ep) for _ in range(writers)]
    results: list[RoundResult] = []
    for _ in range(rounds):
        key = f"race-{uuid.uuid4().hex}"

        def worker(i: int, key=key) -> str:
            try:
                clients[i].put_object(Bucket=bucket, Key=key, Body=f"writer-{i}".encode(), IfNoneMatch="*")
                return "win"
            except Exception as exc:  # noqa: BLE001
                return classify(exc)

        outcomes, t = release(clients, [lambda i=i: worker(i) for i in range(writers)])
        outcomes = [o if isinstance(o, str) else f"error:{type(o).__name__}" for o in outcomes]
        try:
            final = clients[0].get_object(Bucket=bucket, Key=key)["Body"].read()
        except Exception:  # noqa: BLE001
            final = None
        results.append(RoundResult(key, outcomes, final, [i for i, o in enumerate(outcomes) if o == "win"],
                                   t["spread_ms"], t["sent_after_first_answer"]))
    return results


# ---------------------------------------------------------------- E2b: If-Match compare-and-set increments
@dataclass
class CasRound:
    key: str
    initial: int
    outcomes: list[str]
    final: int | None
    spread_ms: float | None = None
    late_sends: int = 0

    @property
    def n_wins(self) -> int:
        return sum(1 for o in self.outcomes if o == "win")

    @property
    def lost_updates(self) -> int:
        """Each successful CAS must add exactly 1 to the counter; fewer means two winners shared one base value."""
        return 0 if self.final is None else max(0, self.initial + self.n_wins - self.final)


def cas_race(ep: Endpoint, bucket: str, rounds: int, writers: int = 8) -> list[CasRound]:
    clients = [make_client(ep) for _ in range(writers)]
    out: list[CasRound] = []
    for _ in range(rounds):
        key = f"cas-{uuid.uuid4().hex}"
        clients[0].put_object(Bucket=bucket, Key=key, Body=b"0")
        read: list = [None] * writers
        for i in range(writers):  # every writer reads the same starting value before the race
            try:
                got = clients[i].get_object(Bucket=bucket, Key=key)
                read[i] = (got["ETag"], int(got["Body"].read()))
            except Exception as exc:  # noqa: BLE001
                read[i] = classify(exc)

        def worker(i: int, key=key) -> str:
            if isinstance(read[i], str):
                raise RuntimeError(read[i])  # could not read: takes no part (release() lets the others go)
            etag, val = read[i]
            try:
                clients[i].put_object(Bucket=bucket, Key=key, Body=str(val + 1).encode(), IfMatch=etag)
                return "win"
            except Exception as exc:  # noqa: BLE001
                return classify(exc)

        outcomes, t = release(clients, [lambda i=i: worker(i) for i in range(writers)])
        outcomes = [o if isinstance(o, str) else str(o.args[0] if o.args else f"error:{type(o).__name__}")
                    for o in outcomes]
        try:
            final = int(clients[0].get_object(Bucket=bucket, Key=key)["Body"].read())
        except Exception:  # noqa: BLE001
            final = None
        out.append(CasRound(key, 0, outcomes, final, t["spread_ms"], t["sent_after_first_answer"]))
    return out


def _timing_summary(results) -> dict:
    return {"send_spread_ms": summary([r.spread_ms for r in results]),
            "rounds_with_a_late_send": sum(r.late_sends > 0 for r in results)}


def summarize_create(results: list[RoundResult]) -> dict:
    n = len(results)
    return {
        "rounds": n,
        "multiple_winner_rounds": sum(r.violation == "multiple_winners" for r in results),
        "winner_not_persisted_rounds": sum(r.violation == "winner_not_persisted" for r in results),
        "zero_winner_rounds": sum(r.n_wins == 0 for r in results),
        "error_rounds": sum(any(o.startswith("error") for o in r.outcomes) for r in results),
        "max_winners_in_a_round": max((r.n_wins for r in results), default=0),
        **_timing_summary(results),
    }


def summarize_cas(results: list[CasRound]) -> dict:
    return {
        "rounds": len(results),
        "rounds_with_lost_update": sum(r.lost_updates > 0 for r in results),
        "total_lost_updates": sum(r.lost_updates for r in results),
        "error_rounds": sum(any(o.startswith("error") for o in r.outcomes) for r in results),
        **_timing_summary(results),
    }


# ---------------------------------------------------------------- E2m: multipart-completion create race
def multipart_create_race(ep: Endpoint, bucket: str, rounds: int, writers: int = 4) -> list[RoundResult]:
    """Writers each upload one part, then complete concurrently with If-None-Match:* (the SeaweedFS #12208 variant).
    The uploads and their parts are created before the race, so the racing requests are the completions."""
    clients = [make_client(ep) for _ in range(writers)]
    results: list[RoundResult] = []
    for _ in range(rounds):
        key = f"mpu-{uuid.uuid4().hex}"
        ready: list = [None] * writers
        for i, c in enumerate(clients):
            try:
                mp = c.create_multipart_upload(Bucket=bucket, Key=key)
                part = c.upload_part(Bucket=bucket, Key=key, UploadId=mp["UploadId"], PartNumber=1,
                                     Body=f"writer-{i}".encode())
                ready[i] = (mp["UploadId"], part["ETag"])
            except Exception as exc:  # noqa: BLE001
                ready[i] = classify(exc)

        def worker(i: int, key=key) -> str:
            if isinstance(ready[i], str):
                raise RuntimeError(ready[i])
            upload_id, etag = ready[i]
            try:
                clients[i].complete_multipart_upload(
                    Bucket=bucket, Key=key, UploadId=upload_id,
                    MultipartUpload={"Parts": [{"ETag": etag, "PartNumber": 1}]}, IfNoneMatch="*",
                )
                return "win"
            except Exception as exc:  # noqa: BLE001
                return classify(exc)

        outcomes, t = release(clients, [lambda i=i: worker(i) for i in range(writers)])
        outcomes = [o if isinstance(o, str) else str(o.args[0] if o.args else f"error:{type(o).__name__}")
                    for o in outcomes]
        try:
            final = clients[0].get_object(Bucket=bucket, Key=key)["Body"].read()
        except Exception:  # noqa: BLE001
            final = None
        results.append(RoundResult(key, outcomes, final, [i for i, o in enumerate(outcomes) if o == "win"],
                                   t["spread_ms"], t["sent_after_first_answer"]))
    return results
