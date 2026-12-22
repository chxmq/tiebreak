"""Print every reported number, from the result files named in results/manifest.json.

    python3 analysis/report_numbers.py            # everything
    python3 analysis/report_numbers.py matrix     # one section

Reports are written from this output, so every number can be traced to one file. A section whose
file is missing from the manifest is skipped with a note, and the script then exits with status 1.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cluster_bootstrap  # noqa: E402
import manifest  # noqa: E402

MAIN = {"create", "cas", "mixed"}  # the main matrix: these workloads through both write paths
MISSING: list[str] = []  # manifest keys without a file


def _get(key: str) -> dict | None:
    try:
        return manifest.data(key)
    except (KeyError, FileNotFoundError):
        print(f"  ({key}: no file in the manifest)")
        MISSING.append(key)
        return None


def checker() -> None:
    d = _get("checker_validation")
    if d:
        for k, v in d.items():
            if k not in ("run", "platform"):
                print(f"  {k}: {str(v)[:300]}")


def matrix() -> None:
    spreads, explored, grand = [], 0, {"rounds": 0, "inconclusive": 0, "no_contention": 0, "gate_broken": 0}
    for s in manifest.STORES:
        d = _get(f"matrix_{s}")
        if not d:
            continue
        st = d[s]
        print(f"\n  {s}  {st.get('version')}  status={st.get('status')}  suspended_s={d['run']['suspended_s']}")
        modes: dict[str, list] = {}
        for c in st["cells"]:
            modes.setdefault(f"{c['versioning']}({c['versioning_actual']})", []).append(c)
            spreads.append(c["send_spread_ms"]["median"] if c.get("send_spread_ms") else None)
            explored = max(explored, c.get("states_explored", 0))
            grand["rounds"] += c["rounds"]
            grand["inconclusive"] += c["inconclusive_rounds"]
            grand["no_contention"] += c["no_contention_rounds"]
            grand["gate_broken"] += c["gate_broken_rounds"]
        for mode, cells in modes.items():
            parts = [f"{c['workload']}/{c['via'][:1]} {c['non_linearizable_rounds']}"
                     + (f"(len {c['non_linearizable_rounds_lenient']})"
                        if c["non_linearizable_rounds_lenient"] != c["non_linearizable_rounds"] else "")
                     + f"/{c['evaluable_rounds']}" for c in cells]
            dp = cells[0].get("delete_probe") or {}
            print(f"    {mode}: " + "  ".join(parts) + f"   probe={cells[0].get('probe_passes')} "
                  f"if_match_delete={dp.get('if_match_honoured')}")
        for name, sel in (("main (create, cas, mixed; both paths)", lambda c: c["workload"] in MAIN),
                          ("single-request path of main", lambda c: c["workload"] in MAIN and c["via"] == "single"),
                          ("multipart path of main", lambda c: c["workload"] in MAIN and c["via"] == "multipart"),
                          ("cdelete", lambda c: c["workload"] == "cdelete"),
                          ("churn", lambda c: c["workload"] == "churn"),
                          ("churn-nocd", lambda c: c["workload"] == "churn-nocd")):
            cs = [c for c in st["cells"] if sel(c)]
            if cs:
                print(f"    total {name}: strict {sum(c['non_linearizable_rounds'] for c in cs)}, lenient "
                      f"{sum(c['non_linearizable_rounds_lenient'] for c in cs)} of "
                      f"{sum(c['evaluable_rounds'] for c in cs)} evaluable rounds in {len(cs)} cells "
                      f"(no contention {sum(c['no_contention_rounds'] for c in cs)}, inconclusive "
                      f"{sum(c['inconclusive_rounds'] for c in cs)}, unknown-outcome ops "
                      f"{sum(c['unknown_outcome_ops'] for c in cs)})")
    sp = sorted(x for x in spreads if x is not None)
    if sp:
        print(f"\n  all stores: {grand}; most states explored in one cell {explored}; "
              f"send spread, median per cell: min {sp[0]} median {sp[len(sp) // 2]} max {sp[-1]} ms")


def conformance() -> None:
    for key in manifest.CONFORMANCE_KEYS:
        for s, v in manifest.conformance_rows(key, _get(key) or {}):
            bad = [c["id"] for c in v["checks"] if not c.get("ok")]
            print(f"  {s}: {len(v['checks']) - len(bad)}/{len(v['checks'])}  differs: {' '.join(bad)}")


def replication() -> None:
    for key in [k for k in manifest.SPEC if k.startswith("rep_")]:
        d = _get(key)
        for c in (d or {}).get("cells", []):
            ci = c.get("ci95") or [float("nan")] * 2
            boot = cluster_bootstrap.interval(c["per_trial"], c["per_trial_evaluated"])
            print(f"  {key} [{d['store']} {d.get('version')}] writers={c['writers']}: {c['events']}/{c['rounds']} = "
                  f"{100 * (c['rate'] or 0):.1f}%  CI {100 * ci[0]:.1f}-{100 * ci[1]:.1f} ({c['ci_method']}); "
                  f"cluster bootstrap {100 * boot[0]:.1f}-{100 * boot[1]:.1f}; per trial "
                  f"{c['per_trial']} of {c['per_trial_evaluated']}; failed trials {c['trials_failed']}; "
                  f"suspended_s {d['run']['suspended_s']}")


def windows() -> None:
    for key in [k for k in manifest.SPEC if k.startswith("window_")]:
        d = _get(key)
        if not d:
            continue
        cond = d["experiment"] == "cond_delete"
        rows = [(abs(r["gap"]) if cond else r["gap"], r["v"]) for r in d["per_round"]
                if r["v"] is not None and r["gap"] is not None]
        errs = sorted(r["err"] for r in d["per_round"] if r.get("err") is not None)
        hit = sorted(g for g, v in rows if v)
        label = manifest.PLATFORM_LABELS[manifest.platform_id(d["platform"])]
        print(f"\n  {key} [{d['store']} {d.get('version')}, {label}]: {len(rows)} evaluated rounds, "
              f"{len(hit)} violations; baseline latency (median ms) "
              f"{ {k: v['median'] for k, v in d['baseline_latency_ms'].items()} }; gap uncertainty median "
              f"{errs[len(errs) // 2]} ms; suspended_s {d['run']['suspended_s']}")
        if hit:
            print(f"    violations at measured gaps from {hit[0]:+.2f} to {hit[-1]:+.2f} ms; middle 95% "
                  f"{hit[int(0.025 * len(hit))]:+.2f} to {hit[min(len(hit) - 1, int(0.975 * len(hit)))]:+.2f} ms")
        step = 0.25 if cond else 0.5
        lo = 0.0 if cond else -8.0
        line = []
        for i in range(int((3.0 if cond else 8.0) - lo) * int(1 / step)):
            a = lo + i * step
            sel = [v for g, v in rows if a <= g < a + step]
            if sel:
                line.append(f"[{a:+.2f},{a + step:+.2f}) {sum(sel)}/{len(sel)}")
        print("    " + "  ".join(line))
        far = [v for g, v in rows if (g >= 3.0 if cond else abs(g) >= 8.0)]
        print(f"    beyond the bins: {sum(far)}/{len(far)}")
        if not cond:
            neg = [v for g, v in rows if g < 0]
            print(f"    delete sent first: {sum(neg)}/{len(neg)}; delete sent second: "
                  f"{len(hit) - sum(neg)}/{len(rows) - len(neg)}")


def crash() -> None:
    d = _get("crash")
    if d:
        for s, v in d.items():
            if isinstance(v, dict) and "trials_run" in v:
                print(f"  {s} {v.get('version')}: flagged keys {v['non_linearizable_keys']} (lenient "
                      f"{v['non_linearizable_keys_lenient']}) of {v['keys_total']} in {v['trials_conclusive']} conclusive "
                      f"trials of {v['trials_run']}; trials with a write in flight at the kill "
                      f"{v['trials_with_a_write_in_flight_at_kill']} ({v['writes_in_flight_at_kill']} writes); "
                      f"acked writes {v['acked_writes']}; unknown ops {v['unknown_ops']}; "
                      f"chosen write send to kill (ms) {v['chosen_write_send_to_kill_ms']}")


def object_lock() -> None:
    d = _get("object_lock_controls")
    if d:
        for k, v in d.items():
            if k not in ("run", "platform"):
                print(f"  controls {k}: {str(v)[:400]}")
    for key in ("object_lock_arm", "object_lock_container"):
        d = _get(key)
        for s, v in (d or {}).items():
            if isinstance(v, dict) and "per_seed" in v:
                print(f"  {s} {v.get('version')}: status {v.get('status')}; "
                      + "; ".join(f"{k}={str(x)[:260]}" for k, x in v.items()
                                  if k not in ("per_seed", "platform", "store", "version", "status", "build")))


def object_lock_races() -> None:
    for key in (k for k in manifest.SPEC if k.startswith("object_lock_races_")):
        for store, result in (_get(key) or {}).items():
            if not isinstance(result, dict) or "protect" not in result:
                continue
            print(f"  {key} {store} {result.get('version')}: {result['status']}")
            for family in ("protect", "upload"):
                for name, cell in result[family].items():
                    print(f"    {family} {name}: {cell.get('summary')}")
    for host in manifest.PLATFORMS:  # fresh-store trials, lock kinds pooled per trial
        trials = [_get(k) or {} for k in manifest.SPEC if k.startswith(f"object_lock_races_{host}_trial")]
        for store in sorted({s for t in trials for s, r in t.items() if isinstance(r, dict) and "protect" in r}):
            cells = [[c["summary"] for c in t[store]["protect"].values()] for t in trials]
            events = [sum(c["lock_ok_version_gone"] for c in t) for t in cells]
            rounds = [sum(c["rounds"] for c in t) for t in cells]
            boot = cluster_bootstrap.interval(events, rounds)
            print(f"  trials {host} {store}: per trial {events} of {rounds}; "
                  f"cluster bootstrap {100 * boot[0]:.1f}-{100 * boot[1]:.1f}%")


def delete_vs_put() -> None:
    for key in (k for k in manifest.SPEC if k.startswith("delete_vs_put_")):
        for store, result in (_get(key) or {}).items():
            if not isinstance(result, dict) or "cells" not in result:
                continue
            print(f"  {key} {store} {result.get('version')}: {result['status']}")
            for mode, cell in result["cells"].items():
                print(f"    {mode}: {cell['summary']}")


def fix_variants() -> None:
    for key in ("fix_variants", "fix_variants_baremetal"):
        for store, result in (_get(key) or {}).items():
            if not isinstance(result, dict) or "cells" not in result:
                continue
            print(f"  {key} {store} {result['version']}:")
            for cell in result["cells"]:
                print(f"    {cell['versioning']}, {cell['writers']} clients: " + ", ".join(
                    f"{variant} {cell[variant]['rounds_with_multiple_successful_deletes']}/{cell[variant]['rounds_evaluated']}"
                    for variant in ("versionid_single", "versionid_list")))


def others() -> None:
    for key in (k for k in manifest.SPEC if k.startswith(("cond_delete_versity_", "new_surfaces_versity_"))):
        d = _get(key)
        if d:
            print(f"  {key}: " + str({k: v for k, v in d.items() if k != "run"})[:1500])
    for key in manifest.PRACTITIONER_KEYS:
        for store, result in (_get(key) or {}).get("stores", {}).items():
            print(f"  {key} {store} {result.get('version')}:")
            for mode, bucket in result["buckets"].items():
                outcomes = {test: v["result"] for test, v in bucket.get("tests", {}).items()}
                print(f"    {mode}: {outcomes or bucket.get('error')}")


SECTIONS = {"checker": checker, "matrix": matrix, "conformance": conformance, "replication": replication,
            "windows": windows, "crash": crash, "object_lock": object_lock, "object_lock_races": object_lock_races,
            "delete_vs_put": delete_vs_put, "fix_variants": fix_variants, "others": others}

def main(names: list[str]) -> int:
    unknown = [name for name in names if name not in SECTIONS]
    if unknown:
        print(f"unknown section: {', '.join(unknown)}; choose from: {', '.join(SECTIONS)}", file=sys.stderr)
        return 2
    del MISSING[:]
    for name in (names or SECTIONS):
        print(f"\n== {name}")
        SECTIONS[name]()
    if MISSING:
        print(f"no result file in results/manifest.json for: {', '.join(MISSING)}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
