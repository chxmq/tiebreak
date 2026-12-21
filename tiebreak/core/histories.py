"""Record full concurrent histories of conditional requests on one key per round, then check linearizability.

Workloads (per round, fresh key, `writers` threads):
  create   every writer: put If-None-Match:*  then get
  cas      client 0 writes an initial value; every writer: get -> put If-Match:<etag read> -> get
  mixed    every writer, `iters` times: get -> (absent ? put If-None-Match:* : put If-Match:<etag>)
  cdelete  client 0 writes an initial value with ETag e0; every writer: delete If-Match:<e0> -> get
  churn / churn-nocd   creates, compare-and-set updates and deletes (conditional deletes only in churn)
Writes go through PutObject ("single") or CompleteMultipartUpload ("multipart"). For multipart, the upload is created
and its part uploaded BEFORE the race, so the racing requests are the completions, which is where the condition is
evaluated.

How the race is started. Each writer prepares its racing request completely (built and signed), and the requests
are then released together at the HTTP layer (core/timing.py). In create, cas and cdelete the racing request is the
conditional one; in mixed and churn it is each writer's first read, and the rest of the writer's requests follow
freely. An operation's interval starts when its request is first written to the socket and ends when the call
returns; both bounds are on the safe side, so the checker never sees two requests as ordered when they overlapped.

A round only says something about concurrency if at least two of its racing requests got a definite answer and were
in flight at the same time. Rounds without that are counted separately (no_contention_rounds) unless they were
flagged anyway, so a result of "0 flagged" cannot hide a cell in which nothing raced.

Every round's history is returned in serialisable form (see serialize_ops), so that verdicts can be re-checked
offline, and every history is judged under both the strict and the lenient model (see linearizability).
"""

from __future__ import annotations

import hashlib
import math
import random
import threading
import time
import uuid

from botocore.exceptions import ClientError, ConnectTimeoutError, EndpointConnectionError

from .linearizability import Op, judge
from .race import Endpoint, make_client, safe_code
from .timing import Gate, summary

RACING = {"create": ("put_inm",), "cas": ("put_im",), "cdelete": ("delete_im",),
          "mixed": ("put_inm", "put_im"),
          "churn": ("put_inm", "put_im", "delete_im", "delete"),
          "churn-nocd": ("put_inm", "put_im", "delete_im", "delete")}
DEFINITE = ("ok", "412", "404", "409")


def _now() -> int:
    return time.perf_counter_ns()  # nanoseconds, monotonic, shared by all threads


def _result(exc: Exception | None) -> str:
    """Map an outcome to the checker's result vocabulary (see _code for the raw status/code).

    ok | 412 | 409 | 404 (NoSuchKey only) | noeffect (any other 4xx, e.g. NoSuchUpload, NoSuchBucket, 400, 403, 501:
    the request was rejected and had no effect; also a connection that could not be opened, because then nothing was
    sent) | unknown (5xx, timeouts, a connection lost after the request was sent: may or may not have taken
    effect)."""
    if exc is None:
        return "ok"
    if isinstance(exc, ClientError):
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode") or 0
        code = exc.response.get("Error", {}).get("Code", "")
        if status == 412 or code == "PreconditionFailed":
            return "412"
        if status == 409 or code == "ConditionalRequestConflict":
            return "409"
        if code in ("NoSuchKey", "NotFound") or (status == 404 and code in ("", "404")):
            return "404"
        if 400 <= status < 500 or status == 501:
            return "noeffect"
    if isinstance(exc, (EndpointConnectionError, ConnectTimeoutError)):
        return "noeffect"
    return "unknown"


def _code(exc: Exception | None, resp: dict | None = None) -> str:
    """Raw outcome for auditing: '2xx', '412:PreconditionFailed', 'EndpointConnectionError', ... (+'/retried').
    The error code is the store's own text, so it is reduced to plain code characters (race.safe_code)."""
    if exc is None:
        retried = (resp or {}).get("ResponseMetadata", {}).get("RetryAttempts", 0)
        return "2xx" + ("/retried" if retried else "")
    if isinstance(exc, ClientError):
        md = exc.response.get("ResponseMetadata", {})
        return f"{md.get('HTTPStatusCode')}:{safe_code(exc.response.get('Error', {}).get('Code', ''))}" + \
            ("/retried" if md.get("RetryAttempts") else "")
    return type(exc).__name__


def _etag_single(body: bytes) -> str:
    return hashlib.md5(body).hexdigest()


def _etag_multipart(body: bytes) -> str:
    return hashlib.md5(hashlib.md5(body).digest()).hexdigest() + "-1"


def _timed(c, fn, **kw) -> tuple:
    """One API call. Returns (start_ns, end_ns, response, exception, was_gated). start is the first socket write of the
    request (after any gate), or the moment of the call if the request was never sent."""
    st = c._ib
    st.clear()
    t0 = _now()
    try:
        resp, exc = fn(**kw), None
    except Exception as e:  # noqa: BLE001
        resp, exc = None, e
    t1 = _now()
    start = st.start_ns
    return (start if start is not None else t0), t1, resp, exc, st.gated


class Recorder:
    def __init__(self):
        self.lock = threading.Lock()
        self.ops: list[Op] = []
        self.payload_to_id: dict[bytes, int] = {}
        self.unsupported = 0
        self.codes: dict[str, int] = {}  # "<op kind> <raw outcome>" -> count, for auditing
        self.gated: list[int] = []  # start times of the requests that were released together

    def code(self, kind: str, raw: str) -> None:
        with self.lock:
            k = f"{kind} {raw}"
            self.codes[k] = self.codes.get(k, 0) + 1

    def new_id(self) -> int:
        with self.lock:
            self.ops.append(None)  # placeholder, filled by add()
            return len(self.ops) - 1

    def note_gated(self, call: int) -> None:
        with self.lock:
            self.gated.append(call)

    def add(self, op: Op, payload: bytes | None = None, gated: bool = False) -> None:
        with self.lock:
            self.ops[op.id] = op
            if payload is not None:
                self.payload_to_id[payload] = op.id
            if gated:
                self.gated.append(op.call)


def _prepare(c, bucket, key, body, via):
    """Untimed setup of a write. PutObject needs none. For multipart it creates the upload and uploads the part;
    returns ("ready", upload_id, part_etag), or ("failed", raw_code, t_start, t_end) if the setup failed."""
    if via == "single":
        return None
    t0 = _now()
    try:
        mp = c.create_multipart_upload(Bucket=bucket, Key=key)
        part = c.upload_part(Bucket=bucket, Key=key, UploadId=mp["UploadId"], PartNumber=1, Body=body)
        return ("ready", mp["UploadId"], part["ETag"])
    except Exception as exc:  # noqa: BLE001
        return ("failed", "setup:" + _code(exc), t0, _now())


def _commit(c, bucket, key, body, via, cond, etag_expected=None, handle=None):
    """The timed conditional write. Returns (call_ns, ret_ns, result, server_etag, raw_code, was_gated)."""
    kw = {}
    if cond == "inm":
        kw["IfNoneMatch"] = "*"
    elif cond == "im":
        kw["IfMatch"] = etag_expected
    if via == "single":
        t0, t1, r, exc, gated = _timed(c, c.put_object, Bucket=bucket, Key=key, Body=body, **kw)
        return t0, t1, _result(exc), (r or {}).get("ETag"), _code(exc, r), gated
    if handle is None:
        handle = _prepare(c, bucket, key, body, via)
    if handle[0] == "failed":  # the setup failed, so the write never happened
        return handle[2], handle[3], "noeffect", None, handle[1], False
    _, upload_id, part_etag = handle
    t0, t1, r, exc, gated = _timed(c, c.complete_multipart_upload, Bucket=bucket, Key=key, UploadId=upload_id,
                                   MultipartUpload={"Parts": [{"ETag": part_etag, "PartNumber": 1}]}, **kw)
    if exc is not None:
        try:
            c.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=upload_id)
        except Exception:  # noqa: BLE001
            pass
    return t0, t1, _result(exc), (r or {}).get("ETag"), _code(exc, r), gated


def _write(c, bucket, key, body, via, cond, etag_expected=None):
    """Setup (if any) immediately followed by the timed write. Returns (call, ret, result, etag, raw_code)."""
    return _commit(c, bucket, key, body, via, cond, etag_expected, _prepare(c, bucket, key, body, via))[:5]


def _get(c, bucket, key):
    """Returns (call_ns, ret_ns, 'ok' | '404' | 'unknown' | raw code, body, etag, was_gated)."""
    st = c._ib
    st.clear()
    t0 = _now()
    try:
        r = c.get_object(Bucket=bucket, Key=key)
        body, exc = r["Body"].read(), None
    except Exception as e:  # noqa: BLE001
        r, body, exc = None, None, e
    t1 = _now()
    start = st.start_ns if st.start_ns is not None else t0
    if exc is None:
        return start, t1, "ok", body, r.get("ETag"), st.gated
    res = _result(exc)
    return start, t1, res if res != "noeffect" else _code(exc), None, None, st.gated


def _payload(ci: int, size: int = 0) -> bytes:
    """A unique body: a readable prefix, padded with random bytes up to `size` if that is larger."""
    body = f"c{ci}-{uuid.uuid4().hex}".encode()
    return body + random.randbytes(size - len(body)) if size > len(body) else body


def record_round(clients, bucket: str, workload: str, via: str, iters: int = 2, seed: str = "",
                 payload_bytes: int = 0) -> tuple[list[Op], Recorder, dict]:
    """Run one round. Returns (operations, recorder, meta); meta says whether the race took place."""
    if workload not in RACING:
        raise ValueError(workload)
    writers = len(clients)
    key = f"hist-{workload}-{via}-{uuid.uuid4().hex}"
    rec = Recorder()
    etag_seen: dict[int, str] = {}  # write op id -> etag the server reported for its payload

    def prepare(ci: int):
        """Payload plus the untimed multipart setup, done before the release so that the timed requests overlap."""
        body = _payload(ci, payload_bytes)
        return body, _prepare(clients[ci], bucket, key, body, via)

    def do_write(ci: int, cond: str | None, expected: str | None = None, prepared=None) -> None:
        body, handle = prepared if prepared is not None else prepare(ci)
        oid = rec.new_id()
        call, ret, res, etag, raw, gated = _commit(clients[ci], bucket, key, body, via, cond, expected, handle)
        kind = {"inm": "put_inm", "im": "put_im", None: "put"}[cond]
        rec.code(kind, raw)
        if raw.startswith("501"):
            rec.unsupported += 1
        computed = _etag_single(body) if via == "single" else _etag_multipart(body)
        op = Op(oid, ci, kind, call, ret if res != "unknown" else math.inf, res, expect_etag=expected,
                etag=etag or computed, seen=ret)
        rec.add(op, body, gated)

    def do_get(ci: int) -> tuple[str | None, bytes | None]:
        oid = rec.new_id()  # reserved before the request so that ids follow the order of the calls
        call, ret, res, body, etag, gated = _get(clients[ci], bucket, key)
        rec.code("get", "2xx" if res == "ok" else res)
        if res not in ("ok", "404"):
            if gated:
                rec.note_gated(call)  # a failed read has no effect and is dropped; its send time is kept
            return None, None
        # the observed body is resolved to a write id after the round, once every payload is known
        rec.add(Op(oid, ci, "get", call, ret, "ok", read=None, read_body=body, read_etag=etag, seen=ret), None, gated)
        return etag, body

    def do_delete(ci: int, expected: str | None) -> None:
        oid = rec.new_id()
        kw = {"IfMatch": expected} if expected else {}
        c = clients[ci]
        t0, t1, r, exc, gated = _timed(c, c.delete_object, Bucket=bucket, Key=key, **kw)
        res, raw = _result(exc), _code(exc, r)
        kind = "delete_im" if expected else "delete"
        rec.code(kind, raw)
        if raw.startswith("501"):
            rec.unsupported += 1
        rec.add(Op(oid, ci, kind, t0, t1 if res != "unknown" else math.inf, res, expect_etag=expected, seen=t1),
                None, gated)

    e0, initial_ok = None, True
    if workload in ("cas", "cdelete"):
        do_write(0, None)
        e0 = rec.ops[0].etag  # ETag of the initial object, as the server reported it
        initial_ok = rec.ops[0].result == "ok"
    gate = Gate(writers)

    def worker(ci: int) -> None:
        st = clients[ci]._ib
        rng = random.Random(f"{seed}:{ci}")  # the client's own choices (churn) are reproducible
        try:
            if workload == "create":
                prepared = prepare(ci)
                st.arm(gate)
                do_write(ci, "inm", prepared=prepared)
                do_get(ci)
            elif workload == "cas":
                etag, body = do_get(ci)
                if etag is None:  # could not read: this writer takes no part, and must not keep the others waiting
                    gate.wait()
                else:
                    prepared = prepare(ci)
                    st.arm(gate)
                    do_write(ci, "im", etag, prepared=prepared)
                do_get(ci)
            elif workload == "cdelete":  # every writer tries to delete the same version: at most one may succeed
                st.arm(gate)
                do_delete(ci, e0)
                do_get(ci)
            elif workload == "mixed":
                st.arm(gate)
                for _ in range(iters):
                    etag, body = do_get(ci)
                    if body is None:
                        do_write(ci, "inm")
                    else:
                        do_write(ci, "im", etag)
            else:  # churn / churn-nocd: creates, CAS updates, deletes (conditional unless -nocd)
                st.arm(gate)
                for _ in range(iters + 1):
                    etag, body = do_get(ci)
                    if body is None:
                        do_write(ci, "inm")
                    else:
                        x = rng.random()
                        if x < 0.5:
                            do_write(ci, "im", etag)
                        elif x < 0.8 and workload == "churn":
                            do_delete(ci, etag)
                        else:
                            do_delete(ci, None)
        finally:
            st.disarm()  # if this writer never sent its racing request, let the others go

    errors: list[BaseException] = []

    def guarded(ci: int) -> None:
        try:
            worker(ci)
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=guarded, args=(ci,), daemon=True) for ci in range(writers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    if errors:
        raise errors[0]
    do_get(0)  # final read after everyone finished

    # resolve reads to the write they observed, and learn server etags per payload
    ops = [o for o in rec.ops if o is not None]
    for o in ops:
        if o.kind == "get":
            body = o.read_body
            if body is None:
                o.read = None
            else:
                o.read = rec.payload_to_id.get(body, -1)
                if o.read != -1 and o.read_etag:
                    etag_seen[o.read] = o.read_etag
    for o in ops:
        if o.kind != "get" and o.id in etag_seen:
            o.etag = etag_seen[o.id]
    meta = contention(ops, workload)
    meta.update(gate_broken=gate.broken, initial_write_ok=initial_ok,
                spread_ms=(max(rec.gated) - min(rec.gated)) / 1e6 if len(rec.gated) >= 2 else None)
    meta["raced"] = bool(meta["raced"] and initial_ok)
    return ops, rec, meta


def contention(ops: list[Op], workload: str) -> dict:
    """Did the round's conditional requests really compete? Computed from the recorded history alone, so it can be
    recomputed from a saved history. raced = at least two racing requests got a definite answer (ok, 412, 404, 409)
    and at least two racing requests were in flight at the same time."""
    racing = [o for o in ops if o.kind in RACING[workload]]
    definite = sum(o.result in DEFINITE for o in racing)
    events = []
    for o in racing:
        end = o.seen if o.seen is not None else o.ret
        if end == math.inf:
            continue
        events += [(o.call, 1), (end, -1)]
    depth = most = 0
    for _, d in sorted(events, key=lambda e: (e[0], -e[1])):
        depth += d
        most = max(most, depth)
    return {"racing_requests": len(racing), "definite_answers": definite, "max_in_flight": most,
            "raced": definite >= 2 and most >= 2}


def serialize_ops(ops: list[Op]) -> list[dict]:
    """Compact, JSON-safe form of one history. Times are whole nanoseconds from the first call; ret=None means the
    outcome is unknown (the operation may or may not have taken effect), and `seen` is then when the error arrived."""
    t0 = min(o.call for o in ops) if ops else 0
    out = []
    for o in sorted(ops, key=lambda o: o.call):
        d = {"id": o.id, "c": o.client, "kind": o.kind, "call": int(o.call - t0),
             "ret": None if o.ret == math.inf else int(o.ret - t0), "result": o.result}
        if o.ret == math.inf and o.seen is not None:
            d["seen"] = int(o.seen - t0)
        if o.kind == "get":
            d["read"] = o.read
        else:
            d["etag"] = o.etag
            if o.expect_etag is not None:
                d["expect"] = o.expect_etag
        out.append(d)
    return out


def ops_from_records(records: list[dict]) -> list[Op]:
    """Inverse of serialize_ops, for offline re-checking."""
    return [Op(d["id"], d["c"], d["kind"], d["call"], math.inf if d["ret"] is None else d["ret"], d["result"],
               expect_etag=d.get("expect"), read=d.get("read"), etag=d.get("etag"),
               seen=d.get("seen", d["ret"])) for d in records]


def conditional_delete_control(ep: Endpoint, bucket: str) -> dict:
    """One client, one request at a time: does the store honour If-Match on DeleteObject at all?

    wrong ETag -> must be refused and the object must stay; right ETag -> ok; the same ETag again -> must be refused.
    A store that fails this ignores the header, and its cdelete rounds then show that, not a race."""
    c = make_client(ep)
    key = f"cdel-control-{uuid.uuid4().hex[:10]}"
    out: dict = {}

    def delete(etag: str) -> str:
        try:
            c.delete_object(Bucket=bucket, Key=key, IfMatch=etag)
            return "ok"
        except Exception as exc:  # noqa: BLE001
            return _result(exc)

    try:
        e0 = c.put_object(Bucket=bucket, Key=key, Body=b"control")["ETag"]
        out["wrong_etag"] = delete('"00000000000000000000000000000000"')
        try:
            c.head_object(Bucket=bucket, Key=key)
            out["object_kept_after_wrong_etag"] = True
        except Exception:  # noqa: BLE001
            out["object_kept_after_wrong_etag"] = False
        out["right_etag"] = delete(e0)
        out["same_etag_again"] = delete(e0)
    except Exception as exc:  # noqa: BLE001
        out["error"] = _code(exc)
    out["if_match_honoured"] = ("error" not in out and out["wrong_etag"] in ("412", "404")
                                and out["object_kept_after_wrong_etag"] and out["right_etag"] == "ok"
                                and out["same_etag_again"] in ("412", "404"))
    return out


def run_histories(ep: Endpoint, bucket: str, workload: str, via: str, rounds: int, writers: int = 4,
                  iters: int = 2, keep_histories: bool = True, seed: int = 0, payload_bytes: int = 0) -> dict:
    """Run `rounds` rounds of one workload and judge every history under the strict and the lenient model.

    non_linearizable_rounds counts strict verdicts (S3's status codes); non_linearizable_rounds_lenient accepts either
    refusal code. A round that is flagged only under the strict model shows a wrong status code, not a safety
    violation. no_contention_rounds are rounds that were not flagged and in which fewer than two racing requests got a
    definite answer while overlapping; rates should be read against evaluable_rounds."""
    clients = [make_client(ep) for _ in range(writers)]
    for c in clients:  # open the connections before the first round, so no round pays for a TCP connect
        try:
            c.head_bucket(Bucket=bucket)
        except Exception:  # noqa: BLE001
            pass
    flagged = flagged_lenient = unknown_ops = unsupported = inconclusive = explored = 0
    rounds_with_unknown = no_contention = gate_broken = multi_win = 0
    codes: dict[str, int] = {}
    in_flight: dict[int, int] = {}
    spreads: list = []
    examples, histories = [], []
    for i in range(rounds):
        round_seed = f"{seed}:{workload}:{via}:{i}"
        ops, rec, meta = record_round(clients, bucket, workload, via, iters, round_seed, payload_bytes)
        unsupported += rec.unsupported
        for k, n in rec.codes.items():
            codes[k] = codes.get(k, 0) + n
        n_unknown = sum(o.result == "unknown" for o in ops)
        unknown_ops += n_unknown
        rounds_with_unknown += n_unknown > 0
        v = judge(ops)
        explored += v["explored"]
        if workload == "create":
            multi_win += sum(o.kind == "put_inm" and o.result == "ok" for o in ops) >= 2
        elif workload == "cdelete":
            multi_win += sum(o.kind == "delete_im" and o.result == "ok" for o in ops) >= 2
        gate_broken += meta["gate_broken"]
        in_flight[meta["max_in_flight"]] = in_flight.get(meta["max_in_flight"], 0) + 1
        spreads.append(meta["spread_ms"])
        if v["strict"] is None:
            inconclusive += 1
        else:
            flagged += not v["strict"]
            flagged_lenient += v["lenient"] is False
            if not v["strict"] and len(examples) < 3:
                examples.append(_describe(ops))
            if v["strict"] and not meta["raced"]:
                no_contention += 1
        if keep_histories:
            histories.append({"round": i, "seed": round_seed, "strict": v["strict"], "lenient": v["lenient"],
                              "raced": meta["raced"], "gate_broken": meta["gate_broken"],
                              "spread_ms": None if meta["spread_ms"] is None else round(meta["spread_ms"], 4),
                              "ops": serialize_ops(ops)})
    out = {"workload": workload, "via": via, "rounds": rounds, "writers": writers, "seed": seed,
           "payload_bytes": payload_bytes,
           "non_linearizable_rounds": flagged, "non_linearizable_rounds_lenient": flagged_lenient,
           "inconclusive_rounds": inconclusive, "no_contention_rounds": no_contention,
           "evaluable_rounds": rounds - inconclusive - no_contention,
           "multi_winner_rounds": multi_win if workload in ("create", "cdelete") else None,
           "unknown_outcome_ops": unknown_ops, "rounds_with_unknown_outcome": rounds_with_unknown,
           "unsupported_ops": unsupported, "states_explored": explored,
           "gate_broken_rounds": gate_broken, "send_spread_ms": summary(spreads),
           "max_in_flight_histogram": {str(k): n for k, n in sorted(in_flight.items())},
           "result_codes": dict(sorted(codes.items())), "examples": examples}
    if keep_histories:
        out["histories"] = histories
    return out


def _describe(ops: list[Op]) -> list[str]:
    t0 = min(o.call for o in ops)
    out = []
    for o in sorted(ops, key=lambda o: o.call):
        ret = "inf" if o.ret == math.inf else f"{(o.ret - t0) / 1e3:.0f}"
        extra = f" read=w{o.read}" if o.kind == "get" else ""
        out.append(f"op{o.id} c{o.client} {o.kind} [{(o.call - t0) / 1e3:.0f},{ret}]us -> {o.result}{extra}")
    return out
