"""E7: crash (SIGKILL) during concurrent conditional updates, restart on the same data, check the histories.

Per trial: K keys, 2 writers per key, each writer does `iters` read-then-conditional-write steps with unique
payloads (If-None-Match:* when absent, If-Match:<etag> otherwise). The kill is aimed at a write: one write is chosen at
random among those attempted in the middle of the run (a step whose read failed attempts no write and is not counted).
It fires a trigger from botocore's before-send hook, when its request is built and signed and about to be written to
the socket; the whole server process group is SIGKILLed a random 0 to 2 ms later (plus however long the main thread
takes to wake), then restarted on the same data directory. Writers keep sending until the kill has happened, so
requests are in flight when it lands; how many were is counted and reported. For the chosen write, the time from its
socket writes to the kill signal (time.perf_counter_ns, the clock of core/timing.py) and whether it had been answered
before the kill are recorded, so the kill timing is measured, not assumed.

A request that fails after it was sent is recorded as "unknown" (may or may not have taken effect); one whose
connection could not be opened was never sent and has no effect. As soon as the store is back, and before any writer
resumes, a fresh client reads every key once (client 8 in the histories), so a missing acknowledged value cannot be
covered up by a later write. Then every writer finishes and the key is read once more (client 9). A history that is
not linearizable here means an acknowledged write was lost or two conflicting writes were both acknowledged, across a
crash. A process kill (unlike power loss) leaves the OS page cache intact, so any acknowledged write must survive it.
"""

from __future__ import annotations

import math
import random
import threading
import time
import uuid

from .histories import DEFINITE, Recorder, _etag_single, _get, _now, _write, serialize_ops
from .linearizability import Op, judge
from .race import make_client
from .stores import crash_restart


def _wait_up(ep, timeout: float = 60.0) -> None:
    c = make_client(ep)
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            c.list_buckets()
            return
        except Exception:  # noqa: BLE001
            time.sleep(0.2)
    raise RuntimeError(f"{ep.name} did not answer within {timeout:.0f} s after the restart")


class _Trigger:
    """Counts attempted writes. The target-th one sets `fired` (and stamps `at`) from botocore's before-send hook: its
    request is built and signed, and only the socket writes are left."""

    def __init__(self, target: int):
        self.target, self.count, self.at = target, 0, None
        self.fired = threading.Event()
        self._lock = threading.Lock()

    def arm(self, c) -> bool:
        """Call just before a write is made through client c. True if it is the chosen write."""
        with self._lock:
            self.count += 1
            if self.count != self.target:
                return False
        c.meta.events.register("before-send.s3", self._fire, unique_id="tiebreak-crash-trigger")
        return True

    def _fire(self, **_kwargs):
        if self.at is None:  # once: the client may send more requests before the kill
            self.at = time.perf_counter_ns()
            self.fired.set()
        return None  # a non-None return would be taken as the response, and the request would never be sent


def _read_all(c, bucket: str, recs: dict, client: int, tries: int = 5) -> int:
    """Read every key once and record it as a get of `client`. These reads decide the verdict, so a failed read is
    retried (a 404 is an answer, not a failure). Returns how many keys could not be read."""
    failed = 0
    for key, rec in recs.items():
        for _ in range(tries):
            t0, t1, res, body, etag, _ = _get(c, bucket, key)
            if res in ("ok", "404"):
                oid = rec.new_id()
                rec.add(Op(oid, client, "get", t0, t1, "ok", read=None, read_body=body, read_etag=etag, seen=t1))
                break
            time.sleep(0.5)
        else:
            failed += 1
    return failed


def trial(store, bucket: str, keys: int = 4, iters: int = 20, pace_s: float = 0.01, seed: int = 0) -> dict:
    rng = random.Random(seed)
    ep = store.endpoint
    recs = {f"crash-{uuid.uuid4().hex[:10]}-{i}": Recorder() for i in range(keys)}
    up = threading.Event()
    up.set()
    # the kill is triggered by the target-th attempted write, somewhere in the middle 40% of all writes
    total_writes = keys * 2 * iters
    trigger = _Trigger(rng.randint(int(0.3 * total_writes), int(0.7 * total_writes)))
    chosen: dict = {}  # send stamps and outcome of the write the kill is aimed at

    def writer(key: str, ci: int) -> None:
        c = make_client(ep)
        rec = recs[key]
        wrng = random.Random(f"{seed}:{key[-1]}:{ci}")
        for _ in range(iters):
            if not up.is_set():
                up.wait(timeout=180)
                c = make_client(ep)
            t0, t1, res, body, etag, _ = _get(c, bucket, key)
            if res not in ("ok", "404"):
                continue  # failed read: no effect, skip this step (and no write is attempted)
            oid = rec.new_id()
            rec.add(Op(oid, ci, "get", t0, t1, "ok", read=None, read_body=body, read_etag=etag, seen=t1))
            payload = f"c{ci}-{uuid.uuid4().hex}".encode()
            cond, expected = ("inm", None) if body is None else ("im", etag)
            oid = rec.new_id()
            is_chosen = trigger.arm(c)
            call, ret, wres, wetag, raw = _write(c, bucket, key, payload, "single", cond, expected)
            if is_chosen:  # copied now: the client's next request clears its send stamps
                chosen.update(first=c._ib.sock_first, sent=c._ib.sent_ns, ret=ret, result=wres)
            kind = "put_inm" if cond == "inm" else "put_im"
            rec.code(kind, raw)
            rec.add(Op(oid, ci, kind, call, ret if wres != "unknown" else math.inf, wres, expect_etag=expected,
                       etag=wetag or _etag_single(payload), seen=ret), payload)
            time.sleep(pace_s * wrng.random() * 2)

    threads = [threading.Thread(target=writer, args=(k, ci), daemon=True) for k in recs for ci in (0, 1)]
    for t in threads:
        t.start()
    deadline = time.time() + 120
    while not trigger.fired.wait(0.05) and time.time() < deadline and any(t.is_alive() for t in threads):
        pass  # if too few writes are attempted to reach the target, do not wait for the deadline
    kill_delay = rng.uniform(0, 0.002)
    time.sleep(kill_delay)  # land at a random point up to 2 ms after the chosen write is about to be sent
    killed: list[int] = []
    # writers stop sending only after the kill; crash_at is taken right after the signal, on the send hook's clock
    downtime = crash_restart(store, on_killed=lambda: (killed.append(_now()), up.clear()))
    crash_at = killed[0]
    reader = make_client(ep)
    # before any writer resumes, so no write can mask a loss; writers are held, so a store that is still starting up
    # (answering 503) gets up to a minute per key
    post_read_failed = _read_all(reader, bucket, recs, 8, tries=120)
    up.set()
    deadline = time.time() + 300
    for t in threads:
        t.join(timeout=max(0.0, deadline - time.time()))
    stuck = sum(t.is_alive() for t in threads)  # a writer still running would leave payloads unregistered
    _wait_up(ep)
    final_read_failed = _read_all(reader, bucket, recs, 9)
    flagged, histories = [], []
    unknown = acked = in_flight = acked_last_500ms = flagged_lenient = 0
    for key, rec in recs.items():
        ops = [o for o in rec.ops if o is not None]
        seen = {}
        for o in ops:
            if o.kind == "get":
                o.read = None if o.read_body is None else rec.payload_to_id.get(o.read_body, -1)
                if o.read not in (None, -1) and o.read_etag:
                    seen[o.read] = o.read_etag
        for o in ops:
            if o.kind != "get" and o.id in seen:
                o.etag = seen[o.id]
        unknown += sum(o.result == "unknown" for o in ops)
        acked += sum(o.kind != "get" and o.result == "ok" for o in ops)
        in_flight += sum(o.kind != "get" and o.call <= crash_at < o.seen for o in ops)
        acked_last_500ms += sum(o.kind != "get" and o.result == "ok" and 0 <= crash_at - o.seen <= 500_000_000
                                for o in ops)
        v = judge(ops) if ops else {"strict": True, "lenient": True}
        tz = min((o.call for o in ops), default=0)
        histories.append({"key": key, "strict": v["strict"], "lenient": v["lenient"], "crash_at": int(crash_at - tz),
                          "ops": serialize_ops(ops)})
        flagged_lenient += v["lenient"] is False
        if v["strict"] is False:
            flagged.append({"key": key, "reason": v["strict_reason"], "ops": len(ops),
                            "lenient_also_flags": v["lenient"] is False, "crash_at_us": (crash_at - tz) / 1e3,
                            "history": [f"op{o.id} c{o.client} {o.kind} [{(o.call - tz) / 1e3:.0f},"
                                        f"{'inf' if o.ret == math.inf else f'{(o.ret - tz) / 1e3:.0f}'}] {o.result}"
                                        + (f" read=w{o.read}" if o.kind == "get" else "")
                                        + (f" if-match={o.expect_etag}" if o.kind == "put_im" else "")
                                        + (f" etag={o.etag}" if o.kind != "get" else "")
                                        for o in sorted(ops, key=lambda o: o.call)]})
    codes = {}
    for rec in recs.values():
        for k, n in rec.codes.items():
            codes[k] = codes.get(k, 0) + n
    ms = lambda t: None if t is None else round((crash_at - t) / 1e6, 3)  # noqa: E731
    out = {"keys": keys, "seed": seed, "downtime_s": round(downtime, 1), "acked_writes": acked, "unknown_ops": unknown,
           "writes_in_flight_at_kill": in_flight, "writes_acked_within_500ms_before_kill": acked_last_500ms,
           # the write the kill was aimed at: kill signal minus its first socket write (headers) and minus its send
           # time (core/timing.py: midpoint of its last write, the body after 100-continue); negative = written only
           # after the kill. Answered = its call had returned with a definite result before the kill signal.
           "kill_delay_ms": round(kill_delay * 1e3, 3), "trigger_to_kill_ms": ms(trigger.at),
           "chosen_write_result": chosen.get("result"),
           "chosen_write_first_write_to_kill_ms": ms(chosen.get("first")),
           "chosen_write_send_to_kill_ms": ms(chosen.get("sent")),
           "chosen_write_answered_before_kill": (chosen["result"] in DEFINITE and chosen["ret"] < crash_at
                                                 if chosen else None),
           "post_restart_reads_failed": post_read_failed, "final_reads_failed": final_read_failed,
           "result_codes": codes, "non_linearizable_keys": len(flagged),
           "non_linearizable_keys_lenient": flagged_lenient,
           "examples": flagged[:2], "histories": histories}
    why = [msg for bad, msg in ((not trigger.fired.is_set(), "no attempted write reached the kill trigger"),
                                (stuck, f"{stuck} writer threads still running"),
                                (post_read_failed, f"{post_read_failed} post-restart reads failed"),
                                (final_read_failed, f"{final_read_failed} final reads failed")) if bad]
    if why:
        # the trial cannot vouch for its keys; flagged keys are still reported, but it is not counted as a clean trial
        out["inconclusive"] = "; ".join(why)
    return out
