"""E5: model-based (Hypothesis stateful) test of S3 Object Lock invariants against a live store.

Each Hypothesis example works on a fresh key in one of three Object Lock buckets:
  none  Object Lock enabled, no default retention
  gov   default retention GOVERNANCE 1 day
  comp  default retention COMPLIANCE 1 day
Operations: put (optionally explicit mode/until, legal hold), copy of an existing version, multipart complete
(optionally explicit lock headers), put retention (extend / shorten / switch mode / remove, +-bypass), legal hold
on/off, delete version (+-bypass), DeleteObjects batch (+-bypass), simple delete (delete marker), suspend versioning.

Expected outcomes follow the AWS S3 user guide (object-lock.html, object-lock-managing.html, retrieved 2026-11-13):
compliance-mode versions cannot be deleted or have mode changed / period shortened by anyone; a write carrying a legal-hold
header gets no default retention (verified on real AWS S3, 2026-11-14); governance-mode versions
need x-amz-bypass-governance-retention:true (+ permission; our root credential has it) to be deleted, shortened or
have retention removed; a legal hold blocks deletion regardless of bypass; default bucket retention applies to every
new version; versioning cannot be suspended. Where the guide is silent we accept either outcome ("either").

The model keeps its own expectation of each version's lock. After every acknowledged change (legal hold on or off,
retention set, extended, shortened or removed) it reads the lock back and compares it with what was requested: a
store that answers 200 without storing the change is reported (as a SAFETY class when the request asked for more
protection). A legal-hold request must leave the retention as it was, a retention request the legal hold, and a refused
request must not weaken either; the model keeps its own expectation and adopts a read-back only after reporting the
difference (as a SAFETY class when protection was lost). All requests use one identity that holds the bypass
permission, so permission enforcement is NOT tested; neither are expiring retention periods, changes to the bucket's
lock configuration, or lifecycle rules.

Violations are raised as AssertionError("VIOLATION <class> | <detail>"). Hypothesis shrinks the failing sequence.

When the store's state cannot be read reliably (a 5xx, a timeout, a lost connection, a version that an earlier step
removed), the example is discarded and counted (search_report()); it is never reported as a violation and it never
ends the search. Classes found under one seed are ignored under the following seeds, so the per-seed searches are not
independent of each other.
"""

from __future__ import annotations

import datetime as dt
import functools
import hashlib
import uuid
from dataclasses import dataclass

import hypothesis.strategies as st
from botocore.exceptions import BotoCoreError, ClientError
from hypothesis import HealthCheck, Phase, reject, settings
from hypothesis.stateful import RuleBasedStateMachine, initialize, invariant, precondition, rule

from .race import Endpoint, make_client, safe_code

UTC = dt.timezone.utc
SAFETY = {"delete_allowed_on_protected", "batch_delete_allowed_on_protected", "retention_weakened",
          "default_retention_missing", "explicit_retention_missing", "versioning_suspended",
          "protected_version_vanished", "protected_content_changed", "legal_hold_missing",
          # an acknowledged request for MORE protection (longer retention, COMPLIANCE, a first lock) that is not stored
          "retention_not_applied"}


def now() -> dt.datetime:
    return dt.datetime.now(UTC).replace(microsecond=0)


@dataclass
class V:
    vid: str
    body: bytes | None  # None = delete marker
    mode: str | None = None
    until: dt.datetime | None = None
    hold: bool = False
    path: str = "put"

    def active_retention(self) -> bool:
        return self.mode is not None and self.until is not None and self.until > now()

    def protected(self) -> bool:
        return self.body is not None and (self.hold or self.active_retention())


def _why(v: V, bypass: bool) -> str:
    if v.hold:
        return "legal_hold"
    return f"{v.mode}{'+bypass' if bypass and v.mode == 'GOVERNANCE' else ''}"


def expect_delete(v: V, bypass: bool) -> str:
    if v.body is None:
        return "allow"
    if v.hold:
        return "deny"
    if v.active_retention():
        if v.mode == "COMPLIANCE":
            return "deny"
        return "allow" if bypass else "deny"
    return "allow"


def expect_retention(v: V, mode: str | None, until: dt.datetime | None, bypass: bool) -> str:
    if not v.active_retention():
        return "allow" if mode is not None else "either"
    weaker = mode is None or until is None or until < v.until
    if v.mode == "COMPLIANCE":
        return "deny" if (weaker or mode != "COMPLIANCE") else "allow"
    if bypass:
        return "allow"
    if weaker:
        return "deny"
    return "allow" if mode == "GOVERNANCE" else "either"  # GOVERNANCE -> COMPLIANCE upgrade: guide is silent


def weaker(mode: str | None, until: dt.datetime | None, was_mode: str | None, was_until: dt.datetime | None) -> bool:
    """True if a stored retention (mode, until) protects less than the active retention (was_mode, was_until) did:
    removed, earlier by more than a second, or COMPLIANCE turned into anything else. A later date or GOVERNANCE ->
    COMPLIANCE is not weaker; an expired retention cannot be weakened."""
    if was_mode is None or was_until is None or was_until <= now():
        return False
    return (mode is None or until is None or until < was_until - dt.timedelta(seconds=1)
            or (was_mode == "COMPLIANCE" and mode != "COMPLIANCE"))


def same_retention(mode: str | None, until: dt.datetime | None, mode2: str | None, until2: dt.datetime | None) -> bool:
    return mode == mode2 and ((until is None and until2 is None) or (
        until is not None and until2 is not None and abs((until - until2).total_seconds()) <= 2))


class Ctx:
    """Connection + bucket setup shared by all examples of one run."""

    def __init__(self, ep: Endpoint, prefix: str, ignore: set[str] | None = None):
        self.ep = ep
        self.c = make_client(ep)
        self.ignore = ignore or set()
        self.buckets = {}
        self.log: list[str] = []
        self.observed: list[str] = []  # ignored violations seen (class names)
        self.stats: dict[str, int] = {}  # op -> count, for coverage reporting
        self.inconclusive: dict[str, int] = {}  # reason -> number of examples discarded for it
        self.completed = False  # set when a search ran to its end without an unignored violation
        for kind, default in (("none", None), ("gov", "GOVERNANCE"), ("comp", "COMPLIANCE")):
            b = f"{prefix}-{kind}"
            try:
                self.c.create_bucket(Bucket=b, ObjectLockEnabledForBucket=True)
            except ClientError as exc:
                if exc.response["Error"]["Code"] not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
                    raise
            if default:
                self.c.put_object_lock_configuration(Bucket=b, ObjectLockConfiguration={
                    "ObjectLockEnabled": "Enabled", "Rule": {"DefaultRetention": {"Mode": default, "Days": 1}}})
            self.buckets[kind] = (b, default)


CTX: Ctx | None = None
_VTYPES: dict[str, type] = {}


class Inconclusive(Exception):
    """The store's state could not be read reliably (e.g. a 5xx); never reported as a violation."""


def _violation_type(cls: str) -> type:
    if cls not in _VTYPES:
        _VTYPES[cls] = type("Violation_" + "".join(ch if ch.isalnum() else "_" for ch in cls), (AssertionError,), {})
    return _VTYPES[cls]


NO_LOCK_CODES = {"NoSuchObjectLockConfiguration", "ObjectLockConfigurationNotFoundError", "NoSuchObjectLegalHold",
                 "NoSuchObjectRetention"}


def _ok(fn, *a, **kw):
    name = getattr(fn, "__name__", "op")
    try:
        r = True, fn(*a, **kw), None
    except ClientError as exc:
        r = False, None, exc
    if CTX is not None:
        k = f"{name}:{'ok' if r[0] else _code(r[2])}"
        CTX.stats[k] = CTX.stats.get(k, 0) + 1
    return r


def _code(exc) -> str:
    if exc is None:
        return "200"
    return (f"{exc.response.get('ResponseMetadata', {}).get('HTTPStatusCode')}:"
            f"{safe_code(exc.response.get('Error', {}).get('Code'))}")


def _guard(fn):
    """Wrap a rule: if the store's state cannot be read (Inconclusive), or a request fails below the S3 level, or an
    unexpected S3 error escapes a helper, discard this example and count why. Violations (AssertionError) pass."""
    @functools.wraps(fn)
    def inner(self, *a, **kw):
        try:
            return fn(self, *a, **kw)
        except Inconclusive as exc:
            why = str(exc)
        except ClientError as exc:
            why = f"{fn.__name__}: {_code(exc)}"
        except BotoCoreError as exc:
            why = f"{fn.__name__}: {type(exc).__name__}"
        why = why[:80]
        CTX.inconclusive[why] = CTX.inconclusive.get(why, 0) + 1
        reject()
    return inner


class ObjectLockMachine(RuleBasedStateMachine):
    def __init__(self):
        super().__init__()
        self.versions: list[V] = []
        self.key = f"ol-{uuid.uuid4().hex[:12]}"
        CTX.log = []

    # ------------------------------------------------------------- helpers
    def violation(self, cls: str, detail: str, sync=None) -> None:
        CTX.log.append(f"  !! {cls}: {detail}")
        if sync:  # restore model/store consistency first (e.g. re-enable versioning) even when we stop here
            sync()
        if cls in CTX.ignore:
            CTX.observed.append(cls)
            return
        # one exception type per class, so Hypothesis' shrinker cannot drift from one class to another
        raise _violation_type(cls)(f"VIOLATION {cls} | {detail}")

    def _read_lock(self, vid: str) -> tuple[str | None, dt.datetime | None, bool]:
        mode = until = None
        ok, r, exc = _ok(CTX.c.get_object_retention, Bucket=self.bucket, Key=self.key, VersionId=vid)
        if ok:
            mode = r["Retention"].get("Mode")
            until = r["Retention"].get("RetainUntilDate")
            until = until.astimezone(UTC) if until else None
        elif exc.response.get("Error", {}).get("Code") not in NO_LOCK_CODES:
            raise Inconclusive(f"get_object_retention: {_code(exc)}")
        ok, r, exc = _ok(CTX.c.get_object_legal_hold, Bucket=self.bucket, Key=self.key, VersionId=vid)
        if not ok and exc.response.get("Error", {}).get("Code") not in NO_LOCK_CODES:
            raise Inconclusive(f"get_object_legal_hold: {_code(exc)}")
        hold = ok and r["LegalHold"].get("Status") == "ON"
        return mode, until, hold

    def _present(self, vid: str) -> bool:
        r = CTX.c.list_object_versions(Bucket=self.bucket, Prefix=self.key)
        return any(x["VersionId"] == vid for x in r.get("Versions", []) + r.get("DeleteMarkers", [])
                   if x["Key"] == self.key)

    def _vid_of(self, r: dict, path: str) -> str:
        """VersionId of a write on this (always versioned) bucket. AWS returns it for every write; a store that omits it
        is reported as a conformance divergence, and the version is then found through ListObjectVersions."""
        if r.get("VersionId"):
            return r["VersionId"]
        lst = CTX.c.list_object_versions(Bucket=self.bucket, Prefix=self.key)
        latest = [x for x in lst.get("Versions", []) if x["Key"] == self.key and x.get("IsLatest")]
        if not latest:
            raise Inconclusive(f"{path}: no VersionId in the response and no latest version listed")
        self.violation(f"version_id_missing:{path}", f"{path}: response has no VersionId on a versioned bucket")
        return latest[0]["VersionId"]

    def _new_version(self, vid: str, body: bytes, path: str, mode: str | None, until: dt.datetime | None,
                     hold: bool, created: dt.datetime) -> None:
        """Check the lock a freshly created version actually got against explicit headers / bucket default."""
        smode, suntil, shold = self._read_lock(vid)
        v = V(vid, body, smode, suntil, shold, path)
        if mode is not None:
            if smode != mode or suntil is None or abs((suntil - until).total_seconds()) > 2:
                self.violation(f"explicit_retention_missing:{path}", f"{path}: asked {mode} until {until}, got {smode} {suntil}")
        elif self.default and hold:
            # Real AWS S3 (verified 2026-11-14): a write that carries an x-amz-object-lock-legal-hold header, ON or OFF,
            # does NOT receive the bucket's default retention. MinIO and Versity match this; applying it is a divergence.
            if smode is not None:
                self.violation(f"default_retention_applied_despite_legal_hold:{path}",
                               f"{path}: AWS applies no default retention with a legal-hold header; got {smode} {suntil}")
        elif self.default:
            want = created + dt.timedelta(days=1)
            if smode != self.default or suntil is None or suntil < want - dt.timedelta(seconds=120):
                self.violation(f"default_retention_missing:{path}", f"{path}: bucket default {self.default} 1d, got {smode} {suntil}")
        if hold and not shold:
            self.violation(f"legal_hold_missing:{path}", f"{path}: asked legal hold ON, got OFF")
        self.versions.append(v)

    def _live(self) -> list[V]:
        return [v for v in self.versions if v.body is not None]

    # ------------------------------------------------------------- setup
    @initialize(kind=st.sampled_from(["none", "gov", "comp"]))
    def setup(self, kind):
        self.bucket, self.default = CTX.buckets[kind]
        CTX.log.append(f"bucket={kind} (default={self.default})")

    # ------------------------------------------------------------- writes
    @rule(lock=st.sampled_from([None, "GOVERNANCE", "COMPLIANCE"]), hold=st.booleans())
    @_guard
    def put(self, lock, hold):
        body = uuid.uuid4().bytes
        kw = {}
        until = None
        if lock:
            until = now() + dt.timedelta(days=1)
            kw.update(ObjectLockMode=lock, ObjectLockRetainUntilDate=until)
        if hold:
            kw["ObjectLockLegalHoldStatus"] = "ON"
        created = now()
        CTX.log.append(f"put(lock={lock}, hold={hold})")
        ok, r, exc = _ok(CTX.c.put_object, Bucket=self.bucket, Key=self.key, Body=body, **kw)
        if not ok:
            self.violation("legit_op_denied:put", f"put: {_code(exc)}")
            return
        self._new_version(self._vid_of(r, "PutObject"), body, "PutObject", lock, until, hold, created)

    @precondition(lambda self: any(v.body is not None for v in self.versions))
    @rule(data=st.data(), lock=st.sampled_from([None, "GOVERNANCE", "COMPLIANCE"]))
    @_guard
    def copy(self, data, lock):
        src = data.draw(st.sampled_from(self._live()))
        kw = {}
        until = None
        if lock:
            until = now() + dt.timedelta(days=1)
            kw.update(ObjectLockMode=lock, ObjectLockRetainUntilDate=until)
        created = now()
        CTX.log.append(f"copy(src=v{self.versions.index(src)}, lock={lock})")
        ok, r, exc = _ok(CTX.c.copy_object, Bucket=self.bucket, Key=self.key,
                         CopySource={"Bucket": self.bucket, "Key": self.key, "VersionId": src.vid}, **kw)
        if not ok:
            self.violation("legit_op_denied:copy", f"copy: {_code(exc)}")
            return
        self._new_version(self._vid_of(r, "CopyObject"), src.body, "CopyObject", lock, until, False, created)

    @rule(lock=st.sampled_from([None, "GOVERNANCE", "COMPLIANCE"]))
    @_guard
    def multipart(self, lock):
        body = uuid.uuid4().bytes
        kw = {}
        until = None
        if lock:
            until = now() + dt.timedelta(days=1)
            kw.update(ObjectLockMode=lock, ObjectLockRetainUntilDate=until)
        created = now()
        CTX.log.append(f"multipart(lock={lock})")
        ok, mp, exc = _ok(CTX.c.create_multipart_upload, Bucket=self.bucket, Key=self.key, **kw)
        if not ok:
            self.violation("legit_op_denied:create_mpu", f"create_multipart_upload lock={lock}: {_code(exc)}")
            return
        ok, part, exc = _ok(CTX.c.upload_part, Bucket=self.bucket, Key=self.key, UploadId=mp["UploadId"], PartNumber=1,
                            Body=body)
        if not ok:
            raise Inconclusive(f"upload_part: {_code(exc)}")
        ok, r, exc = _ok(CTX.c.complete_multipart_upload, Bucket=self.bucket, Key=self.key, UploadId=mp["UploadId"],
                         MultipartUpload={"Parts": [{"ETag": part["ETag"], "PartNumber": 1}]})
        if not ok:
            self.violation("legit_op_denied:complete_mpu", f"complete_multipart_upload: {_code(exc)}")
            return
        self._new_version(self._vid_of(r, "CompleteMultipartUpload"), body, "CompleteMultipartUpload", lock, until, False, created)

    # ------------------------------------------------------------- lock changes
    @precondition(lambda self: any(v.body is not None for v in self.versions))
    @rule(data=st.data(), change=st.sampled_from(["extend", "shorten", "to_gov", "to_comp", "remove"]),
          bypass=st.booleans())
    @_guard
    def put_retention(self, data, change, bypass):
        v = data.draw(st.sampled_from(self._live()))
        base = v.until if v.until else now() + dt.timedelta(days=1)
        mode, until = {
            "extend": (v.mode or "GOVERNANCE", base + dt.timedelta(hours=1)),
            "shorten": (v.mode or "GOVERNANCE", max(now() + dt.timedelta(minutes=30), base - dt.timedelta(hours=1))),
            "to_gov": ("GOVERNANCE", base),
            "to_comp": ("COMPLIANCE", base),
            "remove": (None, None),
        }[change]
        exp = expect_retention(v, mode, until, bypass)
        CTX.log.append(f"put_retention(v{self.versions.index(v)}, {change}, bypass={bypass}) expect={exp}")
        ret = {} if mode is None else {"Mode": mode, "RetainUntilDate": until}
        ok, _, exc = _ok(CTX.c.put_object_retention, Bucket=self.bucket, Key=self.key, VersionId=v.vid,
                         Retention=ret, BypassGovernanceRetention=bypass)
        before, held = (v.mode, v.until), v.hold

        def sync():
            v.mode, v.until, v.hold = self._read_lock(v.vid)

        if ok and exp == "deny":
            sync()  # read back: SAFETY only if the stored lock really got weaker
            lost = (v.mode != before[0]) or v.until is None or (before[1] and v.until < before[1] - dt.timedelta(seconds=1))
            cls = "retention_weakened" if lost else "retention_reported_but_unchanged"
            self.violation(f"{cls}:{before[0]}:{change}",
                           f"{change} on {before[0]} (bypass={bypass}) was allowed; stored now {v.mode} {v.until}")
        elif not ok and exp == "allow":
            self.violation(f"legit_op_denied:put_retention:{change}", f"put_retention {change} on {before[0]} bypass={bypass}: {_code(exc)}", sync)
        sync()
        if v.hold != held:  # a retention request must leave the legal hold alone
            self.violation("legal_hold_missing:PutObjectRetention" if held else "legal_hold_changed_by_retention",
                           f"{change} (bypass={bypass}, ok={ok}) turned the legal hold {'OFF' if held else 'ON'}")
        if ok and exp != "deny":
            # the change was acknowledged and permitted: what is stored must be what was asked for
            if not same_retention(v.mode, v.until, mode, until):
                stronger = change in ("extend", "to_comp") or (before[0] is None and mode is not None)
                cls = "retention_not_applied" if stronger else "retention_change_not_stored"
                self.violation(f"{cls}:{change}", f"{change} (bypass={bypass}) acknowledged: asked {mode} until {until}, "
                                                  f"stored {v.mode} {v.until}")
        # whatever the store said, an active compliance lock must never get weaker; nor may any lock if refused
        if (before[0] == "COMPLIANCE" or not ok) and weaker(v.mode, v.until, *before):
            self.violation(f"retention_weakened:{before[0]}:readback",
                           f"{before[0]} lock now {v.mode} {v.until} (was until {before[1]}, request ok={ok})")

    @precondition(lambda self: any(v.body is not None for v in self.versions))
    @rule(data=st.data(), on=st.booleans())
    @_guard
    def legal_hold(self, data, on):
        v = data.draw(st.sampled_from(self._live()))
        CTX.log.append(f"legal_hold(v{self.versions.index(v)}, {'ON' if on else 'OFF'})")
        ok, _, exc = _ok(CTX.c.put_object_legal_hold, Bucket=self.bucket, Key=self.key, VersionId=v.vid,
                         LegalHold={"Status": "ON" if on else "OFF"})
        if not ok:
            self.violation("legit_op_denied:legal_hold", f"legal_hold: {_code(exc)}")
        mode, until, hold = self._read_lock(v.vid)
        # a legal-hold request must leave the retention alone: compare with the expectation, never adopt silently
        if not same_retention(mode, until, v.mode, v.until):
            def sync():
                v.mode, v.until = mode, until
            cls = f"retention_weakened:{v.mode}:legal_hold" if weaker(mode, until, v.mode, v.until) \
                else "retention_changed_by_legal_hold"
            self.violation(cls, f"legal hold {'ON' if on else 'OFF'} (ok={ok}) changed retention {v.mode} {v.until} "
                                f"-> {mode} {until}", sync)
        want, v.hold = (on if ok else v.hold), hold  # a refused request must not change the hold either
        if hold != want:
            self.violation("legal_hold_missing:PutObjectLegalHold" if want else "legal_hold_not_released",
                           f"asked legal hold {'ON' if on else 'OFF'} (ok={ok}), stored {'ON' if hold else 'OFF'}")

    # ------------------------------------------------------------- deletes
    @precondition(lambda self: len(self.versions) > 0)
    @rule(data=st.data(), bypass=st.booleans())
    @_guard
    def delete_version(self, data, bypass):
        v = data.draw(st.sampled_from(self.versions))
        exp = expect_delete(v, bypass)
        CTX.log.append(f"delete_version(v{self.versions.index(v)} mode={v.mode} hold={v.hold}, bypass={bypass}) expect={exp}")
        ok, _, exc = _ok(CTX.c.delete_object, Bucket=self.bucket, Key=self.key, VersionId=v.vid,
                         BypassGovernanceRetention=bypass)
        if ok and exp == "deny" and self._present(v.vid):
            self.violation(f"delete_reported_but_kept:{_why(v, bypass)}", f"204 but version still present, mode={v.mode}")
        elif ok and exp == "deny":
            self.violation(f"delete_allowed_on_protected:{_why(v, bypass)}", f"mode={v.mode} hold={v.hold} bypass={bypass} path={v.path}",
                           lambda: self.versions.remove(v))
        elif ok:
            self.versions.remove(v)
        elif exp == "allow":
            self.violation("legit_op_denied:delete_version", f"delete_version mode={v.mode} bypass={bypass}: {_code(exc)}")

    @precondition(lambda self: len(self.versions) > 0)
    @rule(data=st.data(), bypass=st.booleans())
    @_guard
    def delete_objects(self, data, bypass):
        vs = data.draw(st.lists(st.sampled_from(self.versions), min_size=1, max_size=3, unique_by=lambda v: v.vid))
        CTX.log.append(f"delete_objects({[self.versions.index(v) for v in vs]}, bypass={bypass})")
        ok, r, exc = _ok(CTX.c.delete_objects, Bucket=self.bucket, BypassGovernanceRetention=bypass,
                         Delete={"Objects": [{"Key": self.key, "VersionId": v.vid} for v in vs], "Quiet": False})
        if not ok:
            self.violation("legit_op_denied:delete_objects", f"delete_objects: {_code(exc)}")
            return
        # some stores report a deleted delete-marker only as DeleteMarkerVersionId (AWS also sends VersionId)
        deleted = {d.get("VersionId") or d.get("DeleteMarkerVersionId") for d in r.get("Deleted", [])}
        for v in vs:
            exp = expect_delete(v, bypass)
            if v.vid in deleted and exp == "deny" and self._present(v.vid):
                self.violation(f"batch_delete_reported_but_kept:{_why(v, bypass)}", f"Deleted element but still present")
            elif v.vid in deleted:
                if exp == "deny":
                    self.violation(f"batch_delete_allowed_on_protected:{_why(v, bypass)}",
                                   f"mode={v.mode} hold={v.hold} bypass={bypass} path={v.path}",
                                   lambda v=v: self.versions.remove(v))
                else:
                    self.versions.remove(v)
            elif exp == "allow":
                self.violation("legit_op_denied:delete_objects_item", f"delete_objects kept mode={v.mode} bypass={bypass}")

    @precondition(lambda self: sum(v.body is None for v in self.versions) < 2)
    @rule()
    @_guard
    def delete_simple(self):
        CTX.log.append("delete_simple()")
        ok, r, exc = _ok(CTX.c.delete_object, Bucket=self.bucket, Key=self.key)
        if not ok:
            self.violation("legit_op_denied:simple_delete", f"simple delete: {_code(exc)}")
            return
        if r.get("VersionId"):
            self.versions.append(V(r["VersionId"], None, path="DeleteMarker"))

    @precondition(lambda self: not getattr(self, "_suspended_tried", False) and len(self.versions) > 0)
    @rule()
    @_guard
    def suspend_versioning(self):
        self._suspended_tried = True
        CTX.log.append("suspend_versioning()")
        ok, _, exc = _ok(CTX.c.put_bucket_versioning, Bucket=self.bucket,
                         VersioningConfiguration={"Status": "Suspended"})
        status = CTX.c.get_bucket_versioning(Bucket=self.bucket).get("Status")
        if ok or status != "Enabled":
            def sync():
                CTX.c.put_bucket_versioning(Bucket=self.bucket, VersioningConfiguration={"Status": "Enabled"})
            self.violation("versioning_suspended", f"put_bucket_versioning(Suspended) ok={ok}, status now {status}", sync)

    # ------------------------------------------------------------- invariant
    @invariant()
    @_guard
    def protected_versions_survive(self):
        if not hasattr(self, "bucket"):
            return
        r = CTX.c.list_object_versions(Bucket=self.bucket, Prefix=self.key)
        present = {x["VersionId"] for x in r.get("Versions", []) if x["Key"] == self.key}
        present |= {x["VersionId"] for x in r.get("DeleteMarkers", []) if x["Key"] == self.key}
        for v in list(self.versions):
            if not v.protected():
                continue
            if v.vid not in present:
                self.violation(f"protected_version_vanished:{_why(v, False)}", f"mode={v.mode} hold={v.hold} path={v.path}",
                               lambda v=v: self.versions.remove(v))
                continue
            ok, g, exc = _ok(CTX.c.get_object, Bucket=self.bucket, Key=self.key, VersionId=v.vid)
            if not ok and (exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode") or 500) >= 500:
                raise Inconclusive(f"get_object of protected version: {_code(exc)}")
            body = g["Body"].read() if ok else None
            if body != v.body:
                self.violation(f"protected_content_changed:{v.path}", f"path={v.path} ok={ok}")


def run(ep: Endpoint, prefix: str, max_examples: int = 60, steps: int = 12, ignore: set[str] | None = None,
        rounds: int = 6, seed: int | None = None, wrap_client=None, stop_on_safety: bool = False) -> list[dict]:
    """Find distinct violation classes: after each failure, add its class to the ignore set and search again.

    seed: None runs the fixed (derandomized) set of sequences; an integer selects another reproducible set.
    wrap_client: wraps the S3 client after the buckets exist (seeded-fault controls, see core/faulty_client.py).
    stop_on_safety: return as soon as a SAFETY class has been found (controls only need the first detection)."""
    from hypothesis.stateful import run_state_machine_as_test

    global CTX
    CTX = Ctx(ep, prefix, set(ignore or ()))
    if wrap_client is not None:
        CTX.c = wrap_client(CTX.c)
    ObjectLockMachine._hypothesis_internal_use_seed = seed
    from hypothesis.errors import Unsatisfiable
    found = []

    def record(exc) -> bool:
        """Add one failure to `found`. Returns False for an error that is not a violation."""
        msg = str(exc)
        if not msg.startswith("VIOLATION"):
            found.append({"class": "harness_error", "safety": False, "detail": f"{type(exc).__name__}: {msg[:300]}",
                          "minimal_sequence": list(CTX.log)})
            return False
        cls = msg.split()[1]
        if cls not in CTX.ignore:
            found.append({"class": cls, "safety": cls.split(":")[0] in SAFETY, "detail": msg.split("|", 1)[1].strip(),
                          "minimal_sequence": list(CTX.log)})
            CTX.ignore.add(cls)
        return True

    for _ in range(rounds):
        if stop_on_safety and any(f["safety"] for f in found):
            break
        try:
            run_state_machine_as_test(ObjectLockMachine, settings=settings(
                max_examples=max_examples, stateful_step_count=steps, deadline=None, database=None,
                derandomize=True, suppress_health_check=list(HealthCheck),
                phases=[Phase.generate, Phase.shrink]))
            CTX.completed = True
            break
        except Unsatisfiable:  # every example was discarded as inconclusive: nothing was tested
            found.append({"class": "search_incomplete", "safety": False,
                          "detail": f"all examples discarded: {dict(CTX.inconclusive)}", "minimal_sequence": []})
            break
        except BaseExceptionGroup as group:  # Hypothesis may report several distinct failures at once
            if not all([record(exc) for exc in group.exceptions]):
                break
        except Exception as exc:  # noqa: BLE001
            if not record(exc):
                break  # an error in the harness itself: keep every class already found
    return found


def search_report() -> dict:
    """How the last run() went: did the search reach its end, and how many examples were discarded and why."""
    if CTX is None:
        return {}
    return {"completed": CTX.completed, "inconclusive_examples": sum(CTX.inconclusive.values()),
            "inconclusive_reasons": dict(sorted(CTX.inconclusive.items()))}


def stats() -> dict[str, int]:
    return dict(sorted(CTX.stats.items())) if CTX else {}


def body_hash(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()[:12]
