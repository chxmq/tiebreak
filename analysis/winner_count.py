"""How many matrix rounds flagged by the lenient linearizability checker would a winner count also catch?

    python3 analysis/winner_count.py [--show N]

Read-only. Reads the matrix result files named in results/manifest.json and their .histories.jsonl.gz companions,
re-judges every round with the project's own checker (tiebreak.core.linearizability.judge / check), applies the
winner-count baseline, and classifies the flagged rounds the baseline misses by single-operation relaxations that the
project's checker accepts.
"""

from __future__ import annotations

import collections
import copy
import gzip
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "analysis"))
import manifest  # noqa: E402
from tiebreak.core.histories import ops_from_records  # noqa: E402
from tiebreak.core.linearizability import _norm, check, judge  # noqa: E402

WORKLOADS = ["create", "cas", "mixed", "cdelete", "churn", "churn-nocd"]
REMOVES = ("delete", "delete_im")


def winner_count(ops: list[dict]) -> tuple[bool, str, bool]:
    """The baseline. Returns (caught, which rule, etag_collision).

    Only definite successes (result == "ok") count as winners.
    (a) >= 2 ok put_inm, and no delete or delete_im in the round that may have removed the object
        (result ok or unknown; also 404 for an unconditional delete, which the model lets remove the object).
    (b) >= 2 ok put_im whose expected ETag (record field "expect", normalised as the checker does) is the same.
    (c) >= 2 ok delete_im whose expected ETag is the same.
    (b) and (c) are sound only if no two different writes in the round carry the same ETag; such rounds are reported
    (etag_collision) and (b)/(c) are not applied to them."""
    ok = [o for o in ops if o["result"] == "ok"]
    removing = [o for o in ops if o["kind"] in REMOVES
                and (o["result"] in ("ok", "unknown") or (o["kind"] == "delete" and o["result"] == "404"))]
    if sum(o["kind"] == "put_inm" for o in ok) >= 2 and not removing:
        return True, "a", False
    etags = [_norm(o.get("etag")) for o in ops if o["kind"] in ("put", "put_inm", "put_im") and o.get("etag")]
    collision = len(etags) != len(set(etags))
    if collision:
        return False, "", True
    for kind, rule in (("put_im", "b"), ("delete_im", "c")):
        exp = collections.Counter(_norm(o.get("expect")) for o in ok if o["kind"] == kind and o.get("expect")
                                  and o["expect"].strip() != "*")
        if any(n >= 2 for n in exp.values()):
            return True, rule, False
    return False, "", False


def lenient_ok(records: list[dict]) -> bool | None:
    v = check(ops_from_records(records), lenient=True)
    return None if v.inconclusive else v.linearizable


def extended_count(ops: list[dict]) -> str:
    """Two counting rules a practitioner could add (sensitivity only; still no reads and no timing):
    (a2) more ok put_inm than 1 + deletes that may have removed the object (each create needs the key absent; the key
         starts absent, and only a delete can make it absent again);
    (d)  two ok conditional requests (put_im or delete_im, any mix) with the same expected ETag (each version can be
         replaced or deleted once)."""
    ok = [o for o in ops if o["result"] == "ok"]
    removing = [o for o in ops if o["kind"] in REMOVES
                and (o["result"] in ("ok", "unknown") or (o["kind"] == "delete" and o["result"] == "404"))]
    if sum(o["kind"] == "put_inm" for o in ok) > 1 + len(removing):
        return "a2"
    exp = collections.Counter(_norm(o["expect"]) for o in ok if o["kind"] in ("put_im", "delete_im")
                              and o.get("expect") and o["expect"].strip() != "*")
    return "d" if any(n >= 2 for n in exp.values()) else ""


def relaxed(records: list[dict], what: str) -> bool | None:
    """Lenient verdict after one group relaxation:
    no_refusals  every refusal (412/404 of put_inm, put_im, delete_im) becomes "noeffect" (no effect, no constraint);
    no_reads     every read is removed (only the outcomes of the writes and deletes remain);
    no_final     the final read (after all writers finished) is removed."""
    final_id = max(records, key=lambda d: d["call"])["id"]
    r = copy.deepcopy(records)
    if what == "no_refusals":
        for d in r:
            if d["result"] in ("412", "404") and d["kind"] in ("put_inm", "put_im", "delete_im"):
                d["result"] = "noeffect"
    elif what == "no_reads":
        r = [d for d in r if d["kind"] != "get"]
    elif what == "no_final":
        r = [d for d in r if d["id"] != final_id]
    elif what == "cond_writes_unconditional":  # every successful put_inm / put_im applied as a plain put
        for d in r:
            if d["kind"] in ("put_inm", "put_im") and d["result"] == "ok":
                d["kind"] = "put"
                d.pop("expect", None)
    elif what == "cond_deletes_unconditional":  # every successful delete_im applied as a plain delete
        for d in r:
            if d["kind"] == "delete_im" and d["result"] == "ok":
                d["kind"] = "delete"
                d.pop("expect", None)
    elif what == "no_reads_no_time":  # reads removed and every operation overlapping every other one
        r = [d for d in r if d["kind"] != "get"]
        for d in r:
            if d["ret"] is not None:
                d["call"], d["ret"] = 0, 1
    elif what == "no_reads_uncond_delete":  # reads removed and delete_im treated as an unconditional delete
        r = [d for d in r if d["kind"] != "get"]
        for d in r:
            if d["kind"] == "delete_im":
                d["kind"] = "delete"
                d.pop("expect", None)
    return lenient_ok(r)


def mechanism(records: list[dict]) -> str:
    """Which single kind of misapplied condition explains a flagged round (reads kept):
    W = it fits if successful conditional writes are applied as plain writes (a write took effect when its condition
    no longer held, e.g. after a concurrent delete); D = it fits if successful conditional deletes are applied as plain
    deletes (a delete removed a version other than the one it named)."""
    w = relaxed(records, "cond_writes_unconditional")
    d = relaxed(records, "cond_deletes_unconditional")
    return {(True, True): "W or D", (True, False): "W", (False, True): "D", (False, False): "neither"}[(bool(w), bool(d))]


def classify(records: list[dict]) -> tuple[str, list]:
    """First matching class, for a round the lenient checker flags and the winner count misses."""
    ext = extended_count(records)
    if ext:
        return f"extended count ({ext})", []
    if relaxed(records, "no_refusals"):
        any_ok = any(d["result"] == "ok" and d["kind"] in ("put_inm", "put_im", "delete_im") for d in records)
        return ("refusal although the condition held" + ("" if any_ok else ", no conditional request succeeded")), []
    if relaxed(records, "no_reads") is False:
        sub = ("; fits if time is ignored" if relaxed(records, "no_reads_no_time") else "") + \
              ("; fits if delete_im is unconditional" if relaxed(records, "no_reads_uncond_delete") else "")
        return "write and delete outcomes contradict each other without any read" + sub + \
            f" [mechanism {mechanism(records)}]", []
    if relaxed(records, "no_final"):
        return f"only the final read shows it [mechanism {mechanism(records)}]", []
    return f"a read during the round contradicts the acknowledged outcomes [mechanism {mechanism(records)}]", []


def describe(records: list[dict]) -> str:
    out = []
    for d in records:
        ret = "inf" if d["ret"] is None else f"{d['ret'] / 1e3:.0f}"
        x = f" read=w{d['read']}" if d["kind"] == "get" else ""
        e = f" etag={(d.get('etag') or '')[:9]}" if d["kind"] != "get" else ""
        ex = f" expect={d['expect'][:9]}" if d.get("expect") else ""
        out.append(f"    w{d['id']} c{d['c']} {d['kind']:9s} [{d['call'] / 1e3:.0f},{ret}]us -> {d['result']}{x}{e}{ex}")
    return "\n".join(out)


def _selftest() -> None:
    w = lambda i, k, r, **x: {"id": i, "c": i, "kind": k, "call": i, "ret": i + 10, "result": r, **x}
    two_creates = [w(0, "put_inm", "ok", etag="a"), w(1, "put_inm", "ok", etag="b")]
    assert winner_count(two_creates)[:2] == (True, "a")
    assert not winner_count(two_creates + [w(2, "delete", "ok")])[0]  # a delete may separate them
    assert extended_count(two_creates + [w(2, "delete", "ok")]) == ""
    assert extended_count(two_creates + [w(2, "put_inm", "ok", etag="c"), w(3, "delete", "ok")]) == "a2"
    cas = [w(0, "put_im", "ok", etag="b", expect='"A"'), w(1, "put_im", "ok", etag="c", expect="a")]
    assert winner_count(cas)[:2] == (True, "b")  # ETags compared as the checker normalises them
    assert extended_count([w(0, "put_im", "ok", etag="b", expect="a"), w(1, "delete_im", "ok", expect="a")]) == "d"
    assert lenient_ok(two_creates) is False and lenient_ok(two_creates[:1]) is True


def main() -> int:
    _selftest()
    show = int(sys.argv[sys.argv.index("--show") + 1]) if "--show" in sys.argv else 0
    table = collections.defaultdict(lambda: collections.Counter())
    cls_tab = collections.defaultdict(collections.Counter)
    mismatch_cells, reverse, collisions, verdict_diff, examples = [], [], 0, 0, collections.defaultdict(list)
    for store in manifest.STORES:
        jpath = manifest.path(f"matrix_{store}")
        cells = json.load(open(jpath))[store]["cells"]
        hpath = manifest.history_path(f"matrix_{store}")
        mine = collections.Counter()
        with gzip.open(hpath, "rt") as f:
            for line in f:
                h = json.loads(line)
                recs = h["ops"]
                v = judge(ops_from_records(recs))
                verdict_diff += (v["strict"], v["lenient"]) != (h["strict"], h["lenient"])
                cell = (h["versioning"], h["workload"], h["via"])
                evaluable = v["strict"] is not None and not (v["strict"] and not h["raced"])
                flagged = v["lenient"] is False
                mine[cell + ("lenient",)] += flagged
                mine[cell + ("strict",)] += v["strict"] is False
                mine[cell + ("evaluable",)] += evaluable
                caught, rule, coll = winner_count(recs)
                collisions += coll
                t = table[(store, h["workload"])]
                t["evaluable"] += evaluable
                t["flagged"] += flagged
                if caught and not flagged:
                    reverse.append((store, cell, h["round"], v["lenient"]))
                if not caught and extended_count(recs) and not flagged:
                    reverse.append(("extended", store, cell, h["round"], v["lenient"]))
                if flagged:
                    if caught:
                        t["caught"] += 1
                        t["rule_" + rule] += 1
                    else:
                        t["missed"] += 1
                        c, fixes = classify(recs)
                        cls_tab[(store, h["workload"])][c] += 1
                        if len(examples[c]) < show:
                            examples[c].append((store, cell, h["round"], recs, fixes))
        for c in cells:
            k = (c["versioning"], c["workload"], c["via"])
            got = (mine[k + ("strict",)], mine[k + ("lenient",)], mine[k + ("evaluable",)])
            want = (c["non_linearizable_rounds"], c["non_linearizable_rounds_lenient"], c["evaluable_rounds"])
            if got != want:
                mismatch_cells.append((store, k, got, want))

    print(f"verdicts differing from the recorded ones: {verdict_diff}")
    print(f"cells whose (strict, lenient, evaluable) differ from the matrix JSON: {len(mismatch_cells)}")
    for m in mismatch_cells:
        print("   ", m)
    print(f"rounds where two writes share an ETag (rules b/c not applied): {collisions}")
    print(f"reverse (winner count or extended count flags, lenient checker does not): {len(reverse)}")
    for r in reverse[:20]:
        print("   ", r)

    print("\nstore                 workload     evaluable flagged(len) caught missed   [a b c]")
    tot = collections.Counter()
    per_wl = collections.defaultdict(collections.Counter)
    for (store, wl), t in sorted(table.items(), key=lambda kv: (manifest.STORES.index(kv[0][0]),
                                                                  WORKLOADS.index(kv[0][1]))):
        tot.update(t)
        per_wl[wl].update(t)
        print(f"{store:21s} {wl:11s} {t['evaluable']:9d} {t['flagged']:12d} {t['caught']:6d} {t['missed']:6d}   "
              f"[{t['rule_a']} {t['rule_b']} {t['rule_c']}]")
    print()
    for wl in WORKLOADS:
        t = per_wl[wl]
        print(f"{'ALL':21s} {wl:11s} {t['evaluable']:9d} {t['flagged']:12d} {t['caught']:6d} {t['missed']:6d}   "
              f"[{t['rule_a']} {t['rule_b']} {t['rule_c']}]")
    print(f"{'ALL':21s} {'all':11s} {tot['evaluable']:9d} {tot['flagged']:12d} {tot['caught']:6d} {tot['missed']:6d}   "
          f"[{tot['rule_a']} {tot['rule_b']} {tot['rule_c']}]")

    print("\nmissed rounds by class (store, workload):")
    allc = collections.Counter()
    for k, c in sorted(cls_tab.items(), key=lambda kv: (manifest.STORES.index(kv[0][0]), WORKLOADS.index(kv[0][1]))):
        allc.update(c)
        print(f"  {k[0]:21s} {k[1]:11s} " + "; ".join(f"{n}: {x}" for x, n in c.most_common()))
    print("  TOTAL: " + "; ".join(f"{n}: {x}" for x, n in allc.most_common()))

    for c, exs in examples.items():
        for store, cell, rnd, recs, fixes in exs:
            print(f"\n== {c} | {store} {cell} round {rnd}")
            print(describe(recs))
    return 1 if mismatch_cells else 0


if __name__ == "__main__":
    raise SystemExit(main())
