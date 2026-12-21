"""Release prepared requests together, or a set time apart, and record when each one was really sent.

Why the release happens here. Threads let go by an ordinary barrier do not send at the same moment: each one still
has to build and sign its request, and in CPython only one thread runs Python code at a time (about 0.3 ms per
request). The barrier is therefore moved to the last possible point. botocore fires `before-send` when a request is
completely built and signed and is about to be handed to the HTTP layer. Every client made by race.make_client
carries a hook on that event; a thread that armed a Gate blocks inside the hook until all parties have arrived. After
the release only the socket write is left.

What is recorded for every request, on time.perf_counter_ns (client side; the server's own timing is not visible):
  hook         the request left the hook (after the gate and after any deliberate delay)
  sock_first   just before the first write of this request to its socket
  sock_before  just before the last write (the headers, or the body of an upload)
  sock_after   just after that last write returned
The send time of a request is the midpoint of its last write; half of that write's duration is the uncertainty.

An earlier version waited in a busy loop, which keeps the interpreter lock and delays the other thread, and a later
one released the threads before their requests were built. Results from both are kept under superseded/ folders only.
"""

from __future__ import annotations

import http.client
import statistics
import threading
import time

_local = threading.local()

if not getattr(http.client.HTTPConnection.send, "_tiebreak", False):
    _plain_send = http.client.HTTPConnection.send

    def _stamped_send(self, data):
        """http.client's send, plus two clock readings for the request that the calling thread is sending."""
        st = getattr(_local, "state", None)
        if st is None:
            return _plain_send(self, data)
        t0 = time.perf_counter_ns()
        try:
            return _plain_send(self, data)
        finally:
            if st.sock_first is None:
                st.sock_first = t0
            st.sock_before, st.sock_after = t0, time.perf_counter_ns()

    _stamped_send._tiebreak = True  # type: ignore[attr-defined]
    http.client.HTTPConnection.send = _stamped_send  # type: ignore[method-assign]


class Gate:
    """A barrier for `parties` requests. It never blocks for ever: if a party fails to arrive within `timeout`
    seconds, or one aborts, everyone is let through and `broken` is set, so the round can be discarded."""

    def __init__(self, parties: int, timeout: float = 30.0):
        self._barrier = threading.Barrier(parties, timeout=timeout)
        self.broken = False

    def wait(self, delay_s: float = 0.0) -> None:
        try:
            self._barrier.wait()
        except threading.BrokenBarrierError:
            self.broken = True
        if delay_s > 0:
            time.sleep(delay_s)  # sleeping releases the interpreter lock; a busy-wait would starve the other threads

    def abort(self) -> None:
        self.broken = True
        self._barrier.abort()


class SendState:
    """Per-client record of the request being sent. A client is used by one thread at a time."""

    __slots__ = ("gate", "delay_s", "gated", "hook", "sock_first", "sock_before", "sock_after", "expect_continue")

    def __init__(self, expect_continue: bool = True):
        self.gate: Gate | None = None
        self.delay_s = 0.0
        self.expect_continue = expect_continue
        self.clear()

    def clear(self) -> None:
        """Forget the stamps of the previous request (an armed gate stays armed)."""
        self.gated = False
        self.hook = self.sock_first = self.sock_before = self.sock_after = None

    def arm(self, gate: Gate, delay_s: float = 0.0) -> None:
        """Hold this client's NEXT request at the HTTP layer until the gate opens, then wait delay_s more."""
        self.gate, self.delay_s = gate, delay_s

    def disarm(self) -> None:
        """Call after the racing request returned. If it never reached the hook (it failed while being built), the
        other parties are released instead of waiting for it."""
        if self.gate is not None:
            gate, self.gate = self.gate, None
            gate.abort()

    @property
    def start_ns(self) -> int | None:
        """A moment that is certainly before the request reached the server: the first socket write, or the hook."""
        return self.sock_first if self.sock_first is not None else self.hook

    @property
    def sent_ns(self) -> float | None:
        """Best estimate of when the whole request was on its way: the midpoint of the last socket write."""
        if self.sock_before is None:
            return None
        return (self.sock_before + self.sock_after) / 2

    @property
    def sent_err_ns(self) -> float | None:
        return None if self.sock_before is None else (self.sock_after - self.sock_before) / 2


def instrument(client, expect_continue: bool = True) -> SendState:
    """Attach the send hook to a boto3 client (done once, by race.make_client). Returns the client's SendState, which
    is also stored as client._ib.

    expect_continue=False removes botocore's `Expect: 100-continue` header from uploads. With the header, an upload
    sends its headers, waits for the server's interim answer and only then sends its body, one extra round trip that
    a delete racing it does not have. The timing experiments switch it off so that the measured gap means the same
    for both requests; everything else keeps the SDK default."""
    st = SendState(expect_continue)

    def _before_send(**_kwargs):
        _local.state = st
        gate = st.gate
        if gate is not None:
            st.gate = None
            st.gated = True
            gate.wait(st.delay_s)
        st.sock_first = st.sock_before = st.sock_after = None
        st.hook = time.perf_counter_ns()
        return None  # botocore sends the request as usual

    client.meta.events.register("before-send.s3", _before_send)
    if not expect_continue:
        import botocore.handlers
        client.meta.events.unregister("before-call.s3", botocore.handlers.add_expect_header)
    client._ib = st
    return st


def release(clients: list, fns: list, delays_ms: list[float] | None = None, timeout: float = 30.0) -> tuple[list, dict]:
    """Run fns[i]() in its own thread. The first request that fns[i] sends through clients[i] is held until every
    party's request is ready; then all are released, party i after delays_ms[i] more.

    Returns (results, timing). An exception raised by fns[i] is returned in its place. timing holds, per party, the
    send time and its uncertainty (ns), the time the call finished, and for the round the spread between the first
    and the last send and the number of requests sent only after another party's answer had already come back."""
    n = len(clients)
    gate = Gate(n, timeout)
    states = [c._ib for c in clients]
    out: list = [None] * n
    done: list = [None] * n
    sent: list = [None] * n
    err: list = [None] * n
    hook: list = [None] * n

    def run(i: int) -> None:
        st = states[i]
        st.clear()
        st.arm(gate, (delays_ms[i] if delays_ms else 0.0) / 1000)
        try:
            out[i] = fns[i]()
        except BaseException as exc:  # noqa: BLE001  (returned to the caller, never lost in a thread)
            out[i] = exc
        finally:
            done[i] = time.perf_counter_ns()
            st.disarm()
            sent[i], err[i], hook[i] = st.sent_ns, st.sent_err_ns, st.hook

    threads = [threading.Thread(target=run, args=(i,), daemon=True) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return out, _round_timing(sent, err, hook, done, gate.broken)


def _round_timing(sent: list, err: list, hook: list, done: list, broken: bool) -> dict:
    have = [s for s in sent if s is not None]
    first_done = min((d for d in done if d is not None), default=None)
    return {"sent_ns": sent, "sent_err_ns": err, "hook_ns": hook, "done_ns": done, "gate_broken": broken,
            "spread_ms": (max(have) - min(have)) / 1e6 if len(have) >= 2 else None,
            "sent_after_first_answer": sum(1 for s in have if first_done is not None and s > first_done)}


def timed_pair(client_a, client_b, fa, fb, gap_ms: float) -> tuple:
    """Send fa's request and fb's request `gap_ms` apart (fb later if gap_ms > 0, fa later if it is negative).

    Returns (result_a, result_b, info). info["gap_ms"] is the gap that was really achieved, send(b) - send(a), with
    its uncertainty info["gap_err_ms"]; both are None if a request was never written to a socket. Latencies run from
    a request's send time to the return of its call. An exception raised by fa or fb is raised again here."""
    (ra, rb), t = release([client_a, client_b], [fa, fb], [max(0.0, -gap_ms), max(0.0, gap_ms)])
    for r in (ra, rb):
        if isinstance(r, BaseException):
            raise r
    (sa, sb), (ea, eb), (ha, hb), (da, db) = t["sent_ns"], t["sent_err_ns"], t["hook_ns"], t["done_ns"]
    both = sa is not None and sb is not None
    info = {"gap_ms": (sb - sa) / 1e6 if both else None,
            "gap_err_ms": (ea + eb) / 1e6 if both else None,
            "hook_gap_ms": (hb - ha) / 1e6 if ha is not None and hb is not None else None,
            "latency_a_ms": (da - sa) / 1e6 if sa is not None else None,
            "latency_b_ms": (db - sb) / 1e6 if sb is not None else None,
            "gate_broken": t["gate_broken"]}
    return ra, rb, info


def summary(values: list) -> dict | None:
    """Median, quartiles and range of a list of numbers (None if empty)."""
    v = sorted(x for x in values if x is not None)
    if not v:
        return None
    q = statistics.quantiles(v, n=4) if len(v) >= 4 else [v[0], statistics.median(v), v[-1]]
    return {"n": len(v), "median": round(statistics.median(v), 3), "p25": round(q[0], 3), "p75": round(q[2], 3),
            "min": round(v[0], 3), "max": round(v[-1], 3)}
