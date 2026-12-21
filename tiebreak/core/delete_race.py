"""Targeted check: DeleteObject with If-Match on the same ETag, sequential and concurrent, per versioning mode.

Expected (AWS docs, conditional-deletes.html): once the object (current version) is deleted, a further
If-Match:<old etag> delete must fail (412, or 404 when the key no longer exists). Concurrently, exactly one wins.

The racing requests are released together at the HTTP layer (core/timing.py). Every probe reports how far apart
they were really sent, and how many rounds had a request that failed for another reason (5xx, timeout, connection
error, an unexpected status): such a round cannot show the absence of a violation, so rates should be read against
`rounds_evaluated`.
"""

from __future__ import annotations

import uuid

from .histories import _result
from .race import make_client
from .timing import release, summary

CLEAN = ("ok", "412", "404", "409")  # answers that say what the store decided


def _outcomes(res: list) -> list[str]:
    return [r if isinstance(r, str) else "unknown" for r in res]  # an exception in a worker: outcome unknown


def _timing(rows: list[dict]) -> dict:
    return {"send_spread_ms": summary([t["spread_ms"] for t in rows]),
            "rounds_with_a_late_send": sum(t["sent_after_first_answer"] > 0 for t in rows),
            "rounds_with_gate_broken": sum(t["gate_broken"] for t in rows)}


def _del(c, b, k, etag):
    try:
        r = c.delete_object(Bucket=b, Key=k, IfMatch=etag)
        status = r.get("ResponseMetadata", {}).get("HTTPStatusCode")
        return "ok" if status in (200, 204) else f"status-{status}"
    except Exception as exc:  # noqa: BLE001
        return _result(exc)


def _markers(c, b, k) -> int:
    v = c.list_object_versions(Bucket=b, Prefix=k)
    return sum(1 for m in v.get("DeleteMarkers", []) if m["Key"] == k)


def sequential(ep, bucket: str, rounds: int = 20) -> dict:
    c = make_client(ep)
    outcomes = {}
    for _ in range(rounds):
        k = f"seqdel-{uuid.uuid4().hex[:10]}"
        etag = c.put_object(Bucket=bucket, Key=k, Body=uuid.uuid4().bytes)["ETag"]
        first, second = _del(c, bucket, k, etag), _del(c, bucket, k, etag)
        outcomes[(first, second)] = outcomes.get((first, second), 0) + 1
    return {f"{a}->{b}": n for (a, b), n in outcomes.items()}


def wrong_etag_control(ep, bucket: str, rounds: int = 10, writers: int = 4) -> dict:
    """Same race with a WRONG etag: every request must fail and the object must survive (shows If-Match is honoured)."""
    clients = [make_client(ep) for _ in range(writers)]
    bad = 0
    for _ in range(rounds):
        k = f"ctl-{uuid.uuid4().hex[:10]}"
        clients[0].put_object(Bucket=bucket, Key=k, Body=uuid.uuid4().bytes)
        res, _t = release(clients, [lambda i=i: _del(clients[i], bucket, k, '"00000000000000000000000000000000"')
                                    for i in range(writers)])
        res = _outcomes(res)
        try:
            clients[0].head_object(Bucket=bucket, Key=k)
            alive = True
        except Exception:  # noqa: BLE001
            alive = False
        bad += (res.count("ok") > 0) or not alive
    return {"rounds": rounds, "rounds_where_wrong_etag_delete_succeeded_or_object_lost": bad}


def concurrent(ep, bucket: str, rounds: int = 50, writers: int = 4) -> dict:
    clients = [make_client(ep) for _ in range(writers)]
    for c in clients:  # open the connections first, so no round pays for a TCP connect
        try:
            c.head_bucket(Bucket=bucket)
        except Exception:  # noqa: BLE001
            pass
    multi, wins_hist, errors, setup_failed = 0, {}, 0, 0
    versioned = clients[0].get_bucket_versioning(Bucket=bucket).get("Status") == "Enabled"
    markers_when_multi: dict[int, int] = {}
    codes: dict[str, int] = {}
    timing = []
    for _ in range(rounds):
        k = f"condel-{uuid.uuid4().hex[:10]}"
        try:
            etag = clients[0].put_object(Bucket=bucket, Key=k, Body=uuid.uuid4().bytes)["ETag"]
        except Exception:  # noqa: BLE001  (the round never raced; counted, not hidden)
            setup_failed += 1
            continue
        res, t = release(clients, [lambda i=i: _del(clients[i], bucket, k, etag) for i in range(writers)])
        res = _outcomes(res)
        timing.append(t)
        for r in res:
            codes[r] = codes.get(r, 0) + 1
        n = res.count("ok")
        if n < 2 and any(r not in CLEAN for r in res):
            errors += 1  # no violation seen, but a request failed for another reason: the round proves nothing
            continue
        wins_hist[n] = wins_hist.get(n, 0) + 1
        multi += n >= 2
        if n >= 2 and versioned:  # server-side evidence: one delete marker per executed delete
            m = _markers(clients[0], bucket, k)
            markers_when_multi[m] = markers_when_multi.get(m, 0) + 1
    return {"rounds": rounds, "writers": writers, "rounds_with_multiple_successful_deletes": multi,
            "rounds_evaluated": rounds - errors - setup_failed, "rounds_with_error": errors,
            "rounds_setup_failed": setup_failed, "answers": dict(sorted(codes.items())),
            "successes_per_round_histogram": wins_hist,
            "delete_markers_in_multi_success_rounds (versioning Enabled)": markers_when_multi, **_timing(timing)}


def delete_vs_update(ep, bucket: str, rounds: int = 50) -> dict:
    """A: PUT If-Match:<e0> (update);  B: DELETE If-Match:<e0>, concurrently. At most one may succeed.
    'both_succeeded' with the object now absent = A's acknowledged update is hidden behind B's delete marker."""
    ca, cb, c0 = make_client(ep), make_client(ep), make_client(ep)
    both, both_hidden, errors, tally = 0, 0, 0, {}
    timing = []
    for _ in range(rounds):
        k = f"dvu-{uuid.uuid4().hex[:10]}"
        e0 = c0.put_object(Bucket=bucket, Key=k, Body=b"v0")["ETag"]

        def a():
            try:
                ca.put_object(Bucket=bucket, Key=k, Body=b"v1-update", IfMatch=e0)
                return "ok"
            except Exception as exc:  # noqa: BLE001
                return _result(exc)

        res, t = release([ca, cb], [a, lambda: _del(cb, bucket, k, e0)])
        ra, rb = _outcomes(res)
        timing.append(t)
        tally[(ra, rb)] = tally.get((ra, rb), 0) + 1
        if ra == "ok" and rb == "ok":
            both += 1
            try:
                c0.head_object(Bucket=bucket, Key=k)
            except Exception:  # noqa: BLE001
                both_hidden += 1
        elif ra not in CLEAN or rb not in CLEAN:
            errors += 1
    return {"rounds": rounds, "both_succeeded": both, "acked_update_hidden": both_hidden,
            "rounds_evaluated": rounds - errors, "rounds_with_error": errors,
            "outcomes(update,delete)": {f"{x}/{y}": n for (x, y), n in tally.items()}, **_timing(timing)}


def concurrent_versionid(ep, bucket: str, rounds: int = 50, writers: int = 4, list_etag: bool = False) -> dict:
    """Variants fixed in SeaweedFS PR #12624: concurrent DeleteObject(VersionId=v, If-Match=...) on one version.

    list_etag=False: every client sends If-Match: <etag>.
    list_etag=True:  client 0 sends an ETag list ('"<etag>", "<other>"'), the rest a single ETag (the review finding:
                     list/weak If-Match took a different lock path than single-ETag deletes).
    At most one request may succeed; the version is gone after the first.
    """
    clients = [make_client(ep) for _ in range(writers)]
    multi, errors, hist = 0, 0, {}
    timing = []
    for _ in range(rounds):
        k = f"vdel-{uuid.uuid4().hex[:10]}"
        r = clients[0].put_object(Bucket=bucket, Key=k, Body=uuid.uuid4().bytes)
        vid, etag = r.get("VersionId") or "null", r["ETag"]  # versioning-suspended uploads are the "null" version

        def w(i):
            cond = f'{etag}, "00000000000000000000000000000000"' if (list_etag and i == 0) else etag
            try:
                resp = clients[i].delete_object(Bucket=bucket, Key=k, VersionId=vid, IfMatch=cond)
                return "ok" if resp["ResponseMetadata"]["HTTPStatusCode"] in (200, 204) else "other"
            except Exception as exc:  # noqa: BLE001
                return _result(exc)

        res, t = release(clients, [lambda i=i: w(i) for i in range(writers)])
        res = _outcomes(res)
        timing.append(t)
        n = res.count("ok")
        if n < 2 and any(x not in CLEAN for x in res):
            errors += 1
            continue
        hist[n] = hist.get(n, 0) + 1
        multi += n >= 2
    return {"rounds": rounds, "writers": writers, "list_etag": list_etag,
            "rounds_with_multiple_successful_deletes": multi, "rounds_evaluated": rounds - errors,
            "rounds_with_error": errors, "successes_per_round_histogram": hist, **_timing(timing)}
