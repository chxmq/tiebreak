"""Linearizability checker for one S3 key modelled as a conditional (compare-and-set) register.

Algorithm: Wing & Gong search with Lowe's memoisation (the same family Porcupine uses), on per-key histories
(linearizability is compositional, so keys are checked independently).

Operation kinds (all on one key):
  put        unconditional write of a unique payload
  put_inm    write with If-None-Match: *          (PutObject or CompleteMultipartUpload)
  put_im     write with If-Match: <etag>           (PutObject or CompleteMultipartUpload)
  get        read; result is the payload id that was read, or None for "no such key"
  delete     unconditional DeleteObject (state becomes absent; a delete marker counts as absent)
  delete_im  DeleteObject with If-Match: <etag>

Results: "ok", "412" (precondition failed), "404" (no such key), "409" (ConditionalRequestConflict: the request had
no effect, AWS asks the client to retry), "noeffect" (any other 4xx such as NoSuchUpload, or a connection that was
never established: rejected, no effect), or "unknown" (timeout / 5xx / connection lost: the write may or may not
have taken effect). Unknown operations get return time = +infinity and may be linearised with or without their
effect, or dropped entirely (standard treatment of indeterminate operations).

Two models. In both, a conditional request may succeed only if its condition holds, and must be refused if it does
not. They differ in which refusal a store may send:
  strict   the status codes Amazon S3 returns (checked against the real service, results/aws_oracle): If-Match on a
           missing key is refused with 404, If-Match with a stale ETag on an existing key with 412.
  lenient  either refusal code is accepted whenever the condition does not hold.
A history that only the strict model rejects shows a wrong status code, not a broken guarantee.

State: the id of the operation whose payload is currently stored, or None. Payloads are unique per operation, so a
read identifies exactly which write it observed. ETags: etag_of[op_id] is what the server reports for that payload.

What the model cannot see: versions. A delete marker counts as "absent", so an acknowledged version that disappears
behind a delete marker is not detected here; core/lost_version.py checks for that separately.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

ABSENT = None


@dataclass
class Op:
    id: int
    client: int
    kind: str  # put | put_inm | put_im | get | delete | delete_im
    call: float
    ret: float  # math.inf for unknown outcome
    result: str  # ok | 412 | 404 | 409 | noeffect | unknown
    expect_etag: str | None = None  # for put_im and delete_im
    read: int | None = None  # for get: id of the write observed (or None = absent); -1 = value matches no write
    etag: str | None = None  # etag of this op's payload (for writes)
    read_body: bytes | None = None  # raw body a get returned (recording aid)
    read_etag: str | None = None  # etag a get returned (recording aid)
    seen: float | None = None  # when the client got its answer or error (recording aid; equals ret unless unknown)


@dataclass
class Verdict:
    linearizable: bool
    explored: int
    reason: str = ""
    order: list[int] = field(default_factory=list)  # one witness linearisation when linearizable

    @property
    def inconclusive(self) -> bool:
        return self.reason.startswith("search budget")


def _norm(etag: str | None) -> str | None:
    if etag is None:
        return None
    e = etag.strip()
    if e[:2].lower() == "w/":  # weak validator: compared by its opaque value
        e = e[2:]
    return e.strip('"').lower()


def _etag_eq(a: str | None, b: str | None) -> bool:
    return a is not None and b is not None and _norm(a) == _norm(b)


def _matches(state: int | None, op: Op, etag_of: dict[int, str | None]) -> bool:
    """Does an If-Match condition hold? '*' matches any existing object."""
    if state is ABSENT:
        return False
    return (op.expect_etag or "").strip() == "*" or _etag_eq(etag_of.get(state), op.expect_etag)


def _step(state: int | None, op: Op, etag_of: dict[int, str | None], lenient: bool = False) -> list[int | None]:
    """Possible next states if `op` takes effect at this point given its observed result (empty = impossible)."""
    k, r = op.kind, op.result
    if k == "get":
        if op.read == -1:
            return []
        return [state] if state == op.read else []
    if r in ("409", "noeffect"):  # conflict / rejected request (other 4xx): no effect, no constraint on the state
        return [state]
    if k == "put":
        if r == "ok":
            return [op.id]
        if r == "unknown":
            return [op.id, state]
        return []  # an unconditional write has no precondition that could fail and no key that could be missing
    if k == "put_inm":
        cond = state is ABSENT
        if r == "ok":
            return [op.id] if cond else []
        if r == "412":
            return [state] if not cond else []
        if r == "unknown":
            return [op.id, state] if cond else [state]
        return []
    if k in ("put_im", "delete_im"):
        present = state is not ABSENT
        cond = _matches(state, op, etag_of)
        after = op.id if k == "put_im" else ABSENT
        if r == "ok":
            return [after] if cond else []
        if r == "unknown":
            return [after, state] if cond else [state]
        if cond:
            return []  # the condition holds: no refusal is legal
        if r == "412":
            return [state] if present or lenient else []
        if r == "404":
            return [state] if not present or lenient else []
        return []
    if k == "delete":  # unconditional delete (a delete marker in versioned buckets counts as absent)
        if r in ("ok", "404"):
            return [ABSENT]
        if r == "unknown":
            return [ABSENT, state]
        return []
    raise ValueError(f"unknown op kind {k}")


def check(ops: list[Op], initial: int | None = ABSENT, max_states: int = 2_000_000, lenient: bool = False) -> Verdict:
    """Return whether the per-key history is linearizable w.r.t. the conditional-register model.

    The search works on bitmasks held in Python integers, so the number of operations is not limited; a search that
    exceeds max_states returns an inconclusive verdict instead."""
    n = len(ops)
    if n == 0:
        return Verdict(True, 0)
    etag_of = {o.id: o.etag for o in ops}
    # Unknown-outcome ops never constrain others (their return is +inf) and may be dropped.
    required = 0
    for i, o in enumerate(ops):
        if o.result != "unknown":
            required |= 1 << i
    seen: set[tuple[int, int | None]] = set()
    explored = 0
    # each entry: (ops linearised so far, state, chain of (op id, earlier chain) for the witness)
    stack: list[tuple[int, int | None, tuple | None]] = [(0, initial, None)]
    while stack:
        done, state, chain = stack.pop()
        if (done & required) == required:
            order = []
            while chain is not None:
                order.append(chain[0])
                chain = chain[1]
            return Verdict(True, explored, order=order[::-1])
        key = (done, state)
        if key in seen:
            continue
        seen.add(key)
        explored += 1
        if explored > max_states:
            return Verdict(False, explored, reason="search budget exhausted (inconclusive)")
        # earliest return among not-yet-linearised ops bounds which ops may go next
        min_ret = math.inf
        for i in range(n):
            if not (done >> i) & 1 and ops[i].ret < min_ret:
                min_ret = ops[i].ret
        for i in range(n):
            if (done >> i) & 1 or ops[i].call > min_ret:
                continue
            for nxt in _step(state, ops[i], etag_of, lenient):
                stack.append((done | (1 << i), nxt, (ops[i].id, chain)))
    return Verdict(False, explored, reason="no valid linearisation exists")


def judge(ops: list[Op], max_states: int = 2_000_000) -> dict:
    """Both verdicts for one history. Each is True (linearizable), False (not) or None (the search ran out of budget).

    The lenient model accepts every history the strict model accepts. So a history the lenient model rejects is also
    rejected by the strict one, and one the strict model accepts is also accepted by the lenient one, even if the
    other search did not finish."""
    v, vl = check(ops, max_states=max_states, lenient=False), check(ops, max_states=max_states, lenient=True)
    strict = None if v.inconclusive else v.linearizable
    lenient = None if vl.inconclusive else vl.linearizable
    if strict is None and lenient is False:
        strict = False
    if lenient is None and strict is True:
        lenient = True
    return {"strict": strict, "lenient": lenient, "explored": v.explored + vl.explored,
            "strict_reason": v.reason, "lenient_reason": vl.reason}
