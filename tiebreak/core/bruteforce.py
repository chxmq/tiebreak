"""Brute-force linearizability oracle and a random-history generator, used to validate linearizability.check
(tests/test_bruteforce.py and experiments/checker_validation.py).

The oracle shares no code with the checker. Its semantics are the table SPEC below, written from the S3 behaviour
that the conformance checks confirmed on the real service (results/aws_oracle); the checker's own transition function
(linearizability._step) is a separate piece of code. A disagreement between the two therefore points at an error in
the search or in one of the two statements of the model.

The oracle enumerates every subset of the operations with unknown outcome and every order of the chosen operations,
keeps the orders that respect real time (an operation that returned before another was called must come first), and
replays each. It is exponential, so histories are limited to a few operations.
"""

from __future__ import annotations

import itertools
import random

from .linearizability import ABSENT, Op

KINDS = ("put", "put_inm", "put_im", "delete", "delete_im", "get")
ALL_RESULTS = ("ok", "412", "404", "409", "noeffect", "unknown")

# The situation a request meets:  A = no object;  M = an object whose ETag satisfies the request's If-Match;
# X = an object whose ETag does not.  (Without an If-Match header an existing object counts as X.)
# Effects: "write" stores this request's payload, "clear" removes the object, "same" leaves the key as it is.
# A pair that is missing from a row cannot happen: a store that sends that answer in that situation is wrong.
SPEC = {
    ("put", "ok"): {"A": "write", "M": "write", "X": "write"},
    ("put_inm", "ok"): {"A": "write"},
    ("put_inm", "412"): {"M": "same", "X": "same"},
    ("put_im", "ok"): {"M": "write"},
    ("put_im", "412"): {"X": "same"},
    ("put_im", "404"): {"A": "same"},
    ("delete", "ok"): {"A": "clear", "M": "clear", "X": "clear"},
    ("delete", "404"): {"A": "clear", "M": "clear", "X": "clear"},
    ("delete_im", "ok"): {"M": "clear"},
    ("delete_im", "412"): {"X": "same"},
    ("delete_im", "404"): {"A": "same"},
}
# The lenient model also accepts the "other" refusal code whenever the If-Match condition does not hold.
LENIENT_EXTRA = {("put_im", "412"): ("A",), ("put_im", "404"): ("X",),
                 ("delete_im", "412"): ("A",), ("delete_im", "404"): ("X",)}


def _same_etag(a: str | None, b: str | None) -> bool:
    def norm(e: str) -> str:
        e = e.strip()
        return (e[2:] if e[:2] in ("W/", "w/") else e).strip('"').lower()
    return a is not None and b is not None and norm(a) == norm(b)


def spec_next(state, op: Op, etag_of: dict, lenient: bool) -> set:
    """States the key may be in after `op`, read off the table."""
    if op.kind == "get":
        return {state} if (op.read != -1 and op.read == state) else set()
    if op.result in ("409", "noeffect"):
        return {state}
    if state is ABSENT:
        situation = "A"
    elif op.kind in ("put_im", "delete_im") and (op.expect_etag == "*" or _same_etag(etag_of.get(state), op.expect_etag)):
        situation = "M"
    else:
        situation = "X"
    effect_of = {"write": op.id, "clear": ABSENT, "same": state}
    if op.result == "unknown":  # it either happened as a success would have, or it did not happen
        success = SPEC.get((op.kind, "ok"), {}).get(situation)
        return {state} | ({effect_of[success]} if success else set())
    row = dict(SPEC.get((op.kind, op.result), {}))
    if lenient:
        for s in LENIENT_EXTRA.get((op.kind, op.result), ()):
            row[s] = "same"
    return {effect_of[row[situation]]} if situation in row else set()


def brute_force(ops: list[Op], lenient: bool, initial=ABSENT) -> bool:
    etag_of = {o.id: o.etag for o in ops}
    required = [o for o in ops if o.result != "unknown"]
    optional = [o for o in ops if o.result == "unknown"]
    for r in range(len(optional) + 1):
        for extra in itertools.combinations(optional, r):
            chosen = required + list(extra)
            for order in itertools.permutations(chosen):
                pos = {o.id: i for i, o in enumerate(order)}
                if any(a.ret < b.call and pos[a.id] > pos[b.id] for a in chosen for b in chosen if a is not b):
                    continue
                states = {initial}
                for o in order:
                    states = set().union(*(spec_next(s, o, etag_of, lenient) for s in states))
                    if not states:
                        break
                if states:
                    return True
    return False


def _etag(i: int) -> str:
    return f'"{i:032x}"'


def random_history(rng: random.Random, max_ops: int = 6) -> list[Op]:
    """About half of the histories start from a legal sequential execution with overlapping intervals (then possibly
    one mutated result); the rest are fully random, with every result code possible for every kind of request. Most
    histories have four or more operations. This gives a useful mix of linearizable and non-linearizable cases."""
    n = rng.choice([1, 2, 3, 4, 4, 5, 5, 5, 6, 6, 6]) if max_ops >= 6 else rng.randint(1, max_ops)
    ops: list[Op] = []
    if rng.random() < 0.55:
        state, t = None, 0
        for i in range(n):
            kind = rng.choice(KINDS)
            call = t + rng.randint(0, 2)
            ret = call + rng.randint(1, 3)
            t = max(t, call) if rng.random() < 0.5 else ret  # sometimes overlap the next operation
            expect = _etag(rng.choice([o.id for o in ops if o.kind.startswith("put")] or [99])) \
                if kind in ("put_im", "delete_im") else None
            cur = None if state is None else _etag(state)
            if kind == "get":
                ops.append(Op(i, i % 3, "get", call, ret, "ok", read=state))
                continue
            if kind == "put":
                res, state = "ok", i
            elif kind == "put_inm":
                res = "ok" if state is None else "412"
                state = i if res == "ok" else state
            elif kind == "put_im":
                res = "404" if state is None else ("ok" if cur == expect else "412")
                state = i if res == "ok" else state
            elif kind == "delete":
                res, state = "ok", None
            else:
                res = "404" if state is None else ("ok" if cur == expect else "412")
                state = None if res == "ok" else state
            ops.append(Op(i, i % 3, kind, call, ret, res, expect_etag=expect, etag=_etag(i)))
        if ops and rng.random() < 0.5:  # mutate one operation: a different result, an unknown outcome or a wrong read
            o = rng.choice(ops)
            if o.kind == "get":
                o.read = rng.choice([None, -1] + [x.id for x in ops if x.kind.startswith("put")])
            else:
                o.result = rng.choice(ALL_RESULTS)
                if o.result == "unknown":
                    o.ret = float("inf")
        return ops
    for i in range(n):
        kind = rng.choice(KINDS)
        call = rng.randint(0, 10)
        ret = call + rng.randint(1, 5)
        if kind == "get":
            ops.append(Op(i, i % 3, "get", call, ret, "ok", read=rng.choice([None, -1] + list(range(n)))))
            continue
        res = rng.choice(ALL_RESULTS)
        expect = _etag(rng.randint(0, n)) if kind in ("put_im", "delete_im") else None
        ops.append(Op(i, i % 3, kind, call, float("inf") if res == "unknown" else ret, res, expect_etag=expect,
                      etag=_etag(i)))
    return ops
