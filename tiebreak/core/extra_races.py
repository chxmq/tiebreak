"""Races on conditional operations not covered by the other workloads.

copy_create  N clients CopyObject different sources onto one fresh destination with If-None-Match:*; at most 1 may win
copy_cas     destination exists with ETag e0; N clients CopyObject different sources with If-Match:e0; at most 1 may win
batch_delete N clients DeleteObjects([{Key, ETag:e0}]) on the same object; at most 1 may report it deleted
Each round reports the number of successful clients; a round with 2+ successes is a violation. A round in which no
violation was seen but a request failed for another reason (5xx, timeout, connection error), or whose setup failed,
is not evaluated; rates should be read against `rounds_evaluated`. The racing requests are released together at the
HTTP layer (core/timing.py) and the spread between their send times is reported.
"""

from __future__ import annotations

import uuid

from .histories import _result
from .race import make_client
from .timing import release, summary

CLEAN = ("ok", "412", "404", "409", "refused")  # answers that say what the store decided


def _race(clients, fn) -> tuple[list[str], dict]:
    def go(i):
        try:
            return fn(i, clients[i])
        except Exception as exc:  # noqa: BLE001
            return _result(exc)

    res, t = release(clients, [lambda i=i: go(i) for i in range(len(clients))])
    return [r if isinstance(r, str) else "unknown" for r in res], t


class _Tally:
    """Counts per probe: winners per round, rounds that could not be evaluated, and how the requests were sent."""

    def __init__(self, rounds: int, writers: int, label: str):
        self.rounds, self.writers, self.label = rounds, writers, label
        self.multi = self.errors = self.setup_failed = 0
        self.hist: dict[int, int] = {}
        self.timing: list[dict] = []

    def add(self, res: list[str], t: dict) -> None:
        self.timing.append(t)
        n = res.count("ok")
        if n < 2 and any(r not in CLEAN for r in res):
            self.errors += 1
            return
        self.hist[n] = self.hist.get(n, 0) + 1
        self.multi += n >= 2

    def result(self) -> dict:
        return {"rounds": self.rounds, "writers": self.writers, f"rounds_with_multiple_{self.label}": self.multi,
                "rounds_evaluated": self.rounds - self.errors - self.setup_failed, "rounds_with_error": self.errors,
                "rounds_setup_failed": self.setup_failed, f"{self.label}_histogram": self.hist,
                "send_spread_ms": summary([t["spread_ms"] for t in self.timing]),
                "rounds_with_a_late_send": sum(t["sent_after_first_answer"] > 0 for t in self.timing)}


def copy_create(ep, bucket: str, rounds: int, writers: int = 4) -> dict:
    cl = [make_client(ep) for _ in range(writers)]
    tally = _Tally(rounds, writers, "winners")
    for _ in range(rounds):
        srcs = [f"src-{uuid.uuid4().hex[:10]}" for _ in range(writers)]
        dst = f"dst-{uuid.uuid4().hex[:10]}"
        try:
            for i, s in enumerate(srcs):
                cl[0].put_object(Bucket=bucket, Key=s, Body=f"source-{i}".encode())
        except Exception:  # noqa: BLE001
            tally.setup_failed += 1
            continue
        tally.add(*_race(cl, lambda i, c: (c.copy_object(Bucket=bucket, Key=dst,
                                                         CopySource={"Bucket": bucket, "Key": srcs[i]},
                                                         IfNoneMatch="*"), "ok")[1]))
    return tally.result()


def copy_cas(ep, bucket: str, rounds: int, writers: int = 4) -> dict:
    cl = [make_client(ep) for _ in range(writers)]
    tally = _Tally(rounds, writers, "winners")
    for _ in range(rounds):
        srcs = [f"src-{uuid.uuid4().hex[:10]}" for _ in range(writers)]
        dst = f"dst-{uuid.uuid4().hex[:10]}"
        try:
            for i, s in enumerate(srcs):
                cl[0].put_object(Bucket=bucket, Key=s, Body=f"source-{i}-{uuid.uuid4().hex}".encode())
            e0 = cl[0].put_object(Bucket=bucket, Key=dst, Body=b"original")["ETag"]
        except Exception:  # noqa: BLE001
            tally.setup_failed += 1
            continue
        tally.add(*_race(cl, lambda i, c: (c.copy_object(Bucket=bucket, Key=dst,
                                                         CopySource={"Bucket": bucket, "Key": srcs[i]},
                                                         IfMatch=e0), "ok")[1]))
    return tally.result()


def batch_delete(ep, bucket: str, rounds: int, writers: int = 4) -> dict:
    cl = [make_client(ep) for _ in range(writers)]
    tally = _Tally(rounds, writers, "successes")
    for _ in range(rounds):
        k = f"bd-{uuid.uuid4().hex[:10]}"
        try:
            e0 = cl[0].put_object(Bucket=bucket, Key=k, Body=uuid.uuid4().bytes)["ETag"]
        except Exception:  # noqa: BLE001
            tally.setup_failed += 1
            continue

        def one(i, c):
            r = c.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k, "ETag": e0}], "Quiet": False})
            return "ok" if any(d.get("Key") == k for d in r.get("Deleted", [])) else "refused"

        tally.add(*_race(cl, one))
    return tally.result()
