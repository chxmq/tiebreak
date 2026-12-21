"""Concurrent Object Lock races: does a lock that races a delete of the same version keep its promise?

    python -m tiebreak.experiments.object_lock_races --stores minio seaweedfs-4.59 versity-1.12.0 ceph --rounds 50

The stateful Object Lock model (object_lock.py) sends one request at a time. This experiment races them.

protect-vs-delete  On one version: PutObjectLegalHold ON (hold), PutObjectRetention COMPLIANCE (retention), or
                   PutObjectRetention COMPLIANCE over GOVERNANCE with bypass (governance), racing DeleteObject of that
                   VersionId (with bypass for governance). One at a time the second request is refused, 403 after the
                   lock and 404 after the delete (the sequential control checks this on every store), so a round in
                   which both succeed is not linearizable. The version's state afterwards says which answer was false:
                   gone means a lock was acknowledged on a version that was deleted (a safety violation); present
                   means a delete was acknowledged without effect.
upload-vs-delete   PutObject racing a plain DeleteObject of the key, in a bucket with default COMPLIANCE retention,
                   with explicit COMPLIANCE headers, with legal hold ON, and in a plain versioned bucket. Every
                   acknowledged version must stay readable under its VersionId. A version that does not read back is
                   an id_mismatch if its bytes are readable under another listed version, and unreachable otherwise;
                   for native stores the store's files are then searched for the bytes.

The delete is sent `gap` ms after the other request (negative: before it); every round records the gap actually
achieved at the socket (core/timing.py). Nominal gaps are visited in random order. The result file is rewritten after
every cell.
"""

from __future__ import annotations

import argparse
import datetime as dt
import functools
import glob
import os
import random
import time
import uuid
from collections import Counter

from ..core.lost_version import check_version
from ..core.paths import BIN_DIR, ResultFile, env_info
from ..core.race import classify, make_client
from ..core.stores import STARTERS, StoreUnavailable, running, start_ceph, start_versity
from ..core.timing import summary, timed_pair

# Builds added after the core was frozen: Versity source builds (build/bin-versitygw-<label>/versitygw, made from a
# release tag) and the Ceph release image that followed v21.2.0.
for _bin in sorted(glob.glob(f"{BIN_DIR}/bin-versitygw-*/versitygw")):
    _label = _bin.split("bin-versitygw-")[1].split("/")[0]
    STARTERS.setdefault(f"versity-{_label}", functools.partial(start_versity, binary=_bin))
STARTERS.setdefault("ceph-v21.2.1", functools.partial(start_ceph, tag="v21.2.1"))

PROTECT = ("hold", "retention", "governance")
UPLOAD = ("default_compliance", "explicit_compliance", "legal_hold", "plain_versioned")
PROTECT_GAPS = (-0.5, 0.0, 0.5, 1.0, 2.0)
UPLOAD_GAPS = (0.0, 0.5, 1.0, 2.0)


def _until(days: int = 1):
    return dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=days)


def _call(fn) -> tuple[str, object]:
    try:
        return "ok", fn()
    except Exception as exc:  # noqa: BLE001
        return classify(exc), None


class Lab:
    """Clients and buckets of one store."""

    def __init__(self, ep):
        self.a = make_client(ep, expect_continue=False)  # lock requests and uploads
        self.b = make_client(ep, expect_continue=False)  # deletes
        self.c = make_client(ep)                         # setup and checks
        tag = uuid.uuid4().hex[:6]
        self.locked = f"ism-olr-lock-{tag}"
        self.c.create_bucket(Bucket=self.locked, ObjectLockEnabledForBucket=True)
        self.default = f"ism-olr-default-{tag}"
        self.c.create_bucket(Bucket=self.default, ObjectLockEnabledForBucket=True)
        self.c.put_object_lock_configuration(Bucket=self.default, ObjectLockConfiguration={
            "ObjectLockEnabled": "Enabled", "Rule": {"DefaultRetention": {"Mode": "COMPLIANCE", "Days": 1}}})
        self.plain = f"ism-olr-plain-{tag}"
        self.c.create_bucket(Bucket=self.plain)
        self.c.put_bucket_versioning(Bucket=self.plain, VersioningConfiguration={"Status": "Enabled"})
        for cl in (self.a, self.b, self.c):  # open the connections first, so no round pays for a TCP connect
            for bk in (self.locked, self.default, self.plain):
                cl.head_bucket(Bucket=bk)

    # ------------------------------------------------------------------------------------------ protect-vs-delete
    def _version(self, kind: str) -> tuple[str, str, bytes]:
        key, data = uuid.uuid4().hex, uuid.uuid4().bytes
        kw = dict(ObjectLockMode="GOVERNANCE", ObjectLockRetainUntilDate=_until()) if kind == "governance" else {}
        return key, self.c.put_object(Bucket=self.locked, Key=key, Body=data, **kw)["VersionId"], data

    def _lock(self, kind: str, key: str, vid: str):
        bk = self.locked
        if kind == "hold":
            return lambda: self.a.put_object_legal_hold(Bucket=bk, Key=key, VersionId=vid, LegalHold={"Status": "ON"})
        retention = {"Mode": "COMPLIANCE", "RetainUntilDate": _until(2 if kind == "governance" else 1)}
        bypass = {"BypassGovernanceRetention": True} if kind == "governance" else {}
        return lambda: self.a.put_object_retention(Bucket=bk, Key=key, VersionId=vid, Retention=retention, **bypass)

    def _delete(self, kind: str, key: str, vid: str):
        bypass = {"BypassGovernanceRetention": True} if kind == "governance" else {}
        return lambda: self.b.delete_object(Bucket=self.locked, Key=key, VersionId=vid, **bypass)

    def protect_sequential(self, kind: str, rounds: int) -> dict:
        """One request at a time, in both orders: the second request must be refused, and a locked version kept."""
        out = {}
        for order in ("delete_then_lock", "lock_then_delete"):
            seen: dict[str, int] = {}
            for _ in range(rounds):
                key, vid, data = self._version(kind)
                first, second = ((self._delete(kind, key, vid), self._lock(kind, key, vid)) if order == "delete_then_lock"
                                 else (self._lock(kind, key, vid), self._delete(kind, key, vid)))
                r1, r2 = _call(first)[0], _call(second)[0]
                after = check_version(self.c, self.locked, key, vid, data)
                label = f"{r1} then {r2}; version {after}"
                seen[label] = seen.get(label, 0) + 1
            out[order] = seen
        # safe = first request succeeds and the second is refused (Amazon S3 answers 404 and 403; any refusal counts,
        # the codes are kept above); after lock-then-delete the version must still be there
        refused = lambda s: bool(s) and all(  # noqa: E731
            lab.startswith("ok then ") and not lab.startswith("ok then ok;") for lab in s)
        out["correct"] = (refused(out["delete_then_lock"]) and refused(out["lock_then_delete"])
                          and all(lab.endswith("present") for lab in out["lock_then_delete"]))
        return out

    def protect_round(self, kind: str, gap: float) -> dict:
        key, vid, data = self._version(kind)
        (lk, _), (de, _), t = timed_pair(self.a, self.b, lambda: _call(self._lock(kind, key, vid)),
                                         lambda: _call(self._delete(kind, key, vid)), gap)
        after = check_version(self.c, self.locked, key, vid, data)
        return {"gap_nominal_ms": gap, "gap_ms": t["gap_ms"], "gap_err_ms": t["gap_err_ms"],
                "latency_lock_ms": t["latency_a_ms"], "latency_delete_ms": t["latency_b_ms"],
                "lock": lk, "delete": de, "after": after}

    # ------------------------------------------------------------------------------------------- upload-vs-delete
    def _upload_target(self, config: str) -> tuple[str, dict]:
        if config == "default_compliance":
            return self.default, {}
        if config == "explicit_compliance":
            return self.locked, dict(ObjectLockMode="COMPLIANCE", ObjectLockRetainUntilDate=_until())
        if config == "legal_hold":
            return self.locked, dict(ObjectLockLegalHoldStatus="ON")
        return self.plain, {}

    def upload_sequential(self, config: str, rounds: int) -> dict:
        """Upload, then delete the key: the version must stay readable (a plain delete only adds a marker)."""
        bk, kw = self._upload_target(config)
        seen: dict[str, int] = {}
        for _ in range(rounds):
            key, data = uuid.uuid4().hex, uuid.uuid4().bytes
            vid = self.a.put_object(Bucket=bk, Key=key, Body=data, **kw)["VersionId"]
            d = _call(lambda: self.b.delete_object(Bucket=bk, Key=key))[0]
            label = f"delete {d}; version {check_version(self.c, bk, key, vid, data)}"
            seen[label] = seen.get(label, 0) + 1
        return {"outcomes": seen, "correct": bool(seen) and all(lab.endswith("present") for lab in seen)}

    def upload_round(self, config: str, gap: float) -> dict:
        bk, kw = self._upload_target(config)
        key = uuid.uuid4().hex
        st, _ = _call(lambda: self.c.put_object(Bucket=bk, Key=key, Body=b"v0", **kw))
        if st != "ok":
            return {"gap_nominal_ms": gap, "outcome": "setup_failed", "setup": st}
        data = ("ism-olr-payload-" + uuid.uuid4().hex).encode()
        (pu, r), (de, _), t = timed_pair(self.a, self.b, lambda: _call(lambda: self.a.put_object(
            Bucket=bk, Key=key, Body=data, **kw)), lambda: _call(lambda: self.b.delete_object(Bucket=bk, Key=key)), gap)
        rec = {"gap_nominal_ms": gap, "gap_ms": t["gap_ms"], "gap_err_ms": t["gap_err_ms"],
               "latency_put_ms": t["latency_a_ms"], "latency_delete_ms": t["latency_b_ms"], "put": pu, "delete": de}
        vid = r.get("VersionId") if r else None
        if pu != "ok":
            return {**rec, "outcome": "put_failed"}
        if not vid or vid == "null":
            return {**rec, "outcome": "no_version_id"}
        outcome = check_version(self.c, bk, key, vid, data)
        if outcome == "lost":
            outcome = "unreachable"
            for _ in range(3):  # a store may list a version under an id that changes between listings
                time.sleep(0.2)
                for v in self.c.list_object_versions(Bucket=bk, Prefix=key).get("Versions", []):
                    if v["Key"] == key and v["VersionId"] != vid:
                        got = _call(lambda: self.c.get_object(Bucket=bk, Key=key, VersionId=v["VersionId"])["Body"].read())
                        if got == ("ok", data):
                            outcome = "id_mismatch"
                if outcome == "id_mismatch":
                    break
            if outcome == "unreachable":
                rec["payload"] = data.decode()
        return {**rec, "outcome": outcome}


def on_disk(datadir: str, payloads: list[str]) -> int:
    """How many of the payloads occur anywhere in the store's data files (native stores only)."""
    left = {p.encode() for p in payloads}
    found = 0
    for root, _, files in os.walk(os.path.join(datadir, "data")):
        for f in files:
            try:
                with open(os.path.join(root, f), "rb") as fh:
                    blob = fh.read()
            except OSError:
                continue
            hit = {p for p in left if p in blob}
            found += len(hit)
            left -= hit
    return found


def summarize_protect(rows: list[dict]) -> dict:
    both = [r for r in rows if r["lock"] == "ok" and r["delete"] == "ok"]
    return {"rounds": len(rows), "both_ok": len(both),
            "lock_ok_version_gone": sum(r["after"] == "lost" for r in both),
            "delete_ok_version_present": sum(r["after"] == "present" for r in both),
            "codes": dict(sorted(Counter(f"{r['lock']}/{r['delete']}" for r in rows).items())),
            "realised_gap_ms": summary([r["gap_ms"] for r in rows])}


def summarize_upload(rows: list[dict]) -> dict:
    count = lambda o: sum(r["outcome"] == o for r in rows)  # noqa: E731
    checked = sum(r["outcome"] in ("present", "id_mismatch", "unreachable", "wrong_bytes") for r in rows)
    return {"rounds": len(rows), "checked": checked, "present": count("present"), "id_mismatch": count("id_mismatch"),
            "unreachable": count("unreachable"), "wrong_bytes": count("wrong_bytes"),
            "put_failed": count("put_failed"), "no_version_id": count("no_version_id"),
            "setup_failed": count("setup_failed"),
            "read_errors": sum(r["outcome"].startswith("read_error") for r in rows),
            "realised_gap_ms": summary([r.get("gap_ms") for r in rows])}


def by_gap(rows: list[dict], fn) -> dict:
    return {str(g): fn([r for r in rows if r["gap_nominal_ms"] == g]) for g in sorted({r["gap_nominal_ms"] for r in rows})}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--stores", nargs="+", required=True, choices=sorted(STARTERS), metavar="STORE")
    ap.add_argument("--rounds", type=int, default=50, help="rounds per nominal gap")
    ap.add_argument("--sequential", type=int, default=10, help="rounds per order of the sequential controls")
    ap.add_argument("--families", nargs="+", default=["protect", "upload"], choices=["protect", "upload"])
    ap.add_argument("--protect-gaps", nargs="+", type=float, default=list(PROTECT_GAPS), metavar="MS")
    ap.add_argument("--upload-gaps", nargs="+", type=float, default=list(UPLOAD_GAPS), metavar="MS")
    ap.add_argument("--kinds", nargs="+", default=list(PROTECT), choices=PROTECT, help="protect-vs-delete races to run")
    ap.add_argument("--configs", nargs="+", default=list(UPLOAD), choices=UPLOAD, help="upload-vs-delete buckets")
    ap.add_argument("--seed", type=int, default=20261221)
    ap.add_argument("--tag", default="", help="added to the result file name")
    args = ap.parse_args()
    rng = random.Random(args.seed)
    out: dict = {"seed": args.seed}
    code = 0
    stem = "object-lock-races" + (f"-{args.tag}" if args.tag else "")
    with ResultFile("object_lock_races", stem, out) as rf:
        for name in args.stores:
            res = out[name] = {"store": name, "status": "running", "platform": env_info(), "protect": {}, "upload": {}}
            try:
                with running(STARTERS[name]) as st:
                    res.update(version=st.version, build=st.build)
                    lab = Lab(st.endpoint)
                    if "protect" in args.families:
                        for kind in args.kinds:
                            cell = res["protect"][kind] = {"sequential": lab.protect_sequential(kind, args.sequential)}
                            plan = [g for g in args.protect_gaps for _ in range(args.rounds)]
                            rng.shuffle(plan)
                            cell["rounds"] = [lab.protect_round(kind, g) for g in plan]
                            cell["summary"] = summarize_protect(cell["rounds"])
                            cell["by_gap"] = by_gap(cell["rounds"], summarize_protect)
                            rf.save()
                            s = cell["summary"]
                            print(f"{name} {st.version} {kind}: sequential correct={cell['sequential']['correct']} | "
                                  f"both ok {s['both_ok']}/{s['rounds']}, lock acknowledged but version gone "
                                  f"{s['lock_ok_version_gone']}, delete acknowledged but version kept "
                                  f"{s['delete_ok_version_present']}", flush=True)
                    if "upload" in args.families:
                        for config in args.configs:
                            cell = res["upload"][config] = {"sequential": lab.upload_sequential(config, args.sequential)}
                            plan = [g for g in args.upload_gaps for _ in range(args.rounds)]
                            rng.shuffle(plan)
                            cell["rounds"] = [lab.upload_round(config, g) for g in plan]
                            cell["summary"] = summarize_upload(cell["rounds"])
                            cell["by_gap"] = by_gap(cell["rounds"], summarize_upload)
                            lost = [r["payload"] for r in cell["rounds"] if r.get("payload")]
                            cell["unreachable_found_in_store_files"] = (on_disk(st.datadir, lost) if not st.container
                                                                        else None)
                            rf.save()
                            s = cell["summary"]
                            print(f"{name} {st.version} upload/{config}: sequential correct="
                                  f"{cell['sequential']['correct']} | checked {s['checked']}: id_mismatch "
                                  f"{s['id_mismatch']}, unreachable {s['unreachable']} (in store files: "
                                  f"{cell['unreachable_found_in_store_files']})", flush=True)
                res["status"] = "complete"
            except StoreUnavailable as exc:
                res.update(status="store unavailable", error=str(exc)[:300])
                code = max(code, 3)
            except Exception as exc:  # noqa: BLE001
                res.update(status="failed", error=f"{type(exc).__name__}: {str(exc)[:300]}")
                code = max(code, 2)
            rf.save()
    return code


if __name__ == "__main__":
    raise SystemExit(main())
