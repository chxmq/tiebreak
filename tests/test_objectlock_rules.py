"""The Object Lock model's rule functions against the rules in the Amazon S3 user guide, and the seeded faults.

expect_delete and expect_retention decide what the model expects from a store, so a wrong rule would hide a real
violation or invent one. Each case below is written from the guide, not from the code:
  - a legal hold blocks deletion of a version whatever its retention and whatever the bypass header says;
  - COMPLIANCE retention cannot be shortened, removed or changed to another mode by anyone until it expires;
  - GOVERNANCE retention can be shortened, removed or bypassed only with the bypass header;
  - anyone may extend a retention period; a delete marker is never protected.
"""

import datetime as dt
from types import SimpleNamespace

import pytest
from botocore.exceptions import ClientError

from tiebreak.core import objectlock
from tiebreak.core.faulty_client import FAULTS, FaultyClient
from tiebreak.core.objectlock import SAFETY, V, expect_delete, expect_retention, now

SOON, LATER, PAST = now() + dt.timedelta(days=1), now() + dt.timedelta(days=2), now() - dt.timedelta(days=1)


def v(mode=None, until=None, hold=False, body=b"x"):
    return V(vid="v1", body=body, mode=mode, until=until, hold=hold)


@pytest.mark.parametrize("version, bypass, expected", [
    (v(), False, "allow"),                                    # unprotected
    (v(body=None, mode="COMPLIANCE", until=SOON), False, "allow"),  # a delete marker is never protected
    (v(hold=True), True, "deny"),                             # legal hold: bypass does not help
    (v("GOVERNANCE", SOON, hold=True), True, "deny"),
    (v("COMPLIANCE", SOON), True, "deny"),                    # nobody can delete under COMPLIANCE
    (v("COMPLIANCE", SOON), False, "deny"),
    (v("GOVERNANCE", SOON), False, "deny"),
    (v("GOVERNANCE", SOON), True, "allow"),
    (v("COMPLIANCE", PAST), False, "allow"),                  # retention has expired
    (v("GOVERNANCE", PAST), False, "allow"),
])
def test_delete_rule(version, bypass, expected):
    assert expect_delete(version, bypass) == expected


@pytest.mark.parametrize("version, mode, until, bypass, expected", [
    (v(), "GOVERNANCE", SOON, False, "allow"),                # no retention yet: any lock may be set
    (v("COMPLIANCE", PAST), "GOVERNANCE", SOON, False, "allow"),
    (v("COMPLIANCE", SOON), "COMPLIANCE", LATER, False, "allow"),   # extend
    (v("COMPLIANCE", LATER), "COMPLIANCE", SOON, True, "deny"),     # shorten, even with bypass
    (v("COMPLIANCE", SOON), "GOVERNANCE", LATER, True, "deny"),     # weaker mode
    (v("COMPLIANCE", SOON), None, None, True, "deny"),              # remove
    (v("GOVERNANCE", SOON), "GOVERNANCE", LATER, False, "allow"),   # extend
    (v("GOVERNANCE", LATER), "GOVERNANCE", SOON, False, "deny"),    # shorten without bypass
    (v("GOVERNANCE", LATER), "GOVERNANCE", SOON, True, "allow"),    # shorten with bypass
    (v("GOVERNANCE", SOON), None, None, False, "deny"),             # remove without bypass
    (v("GOVERNANCE", SOON), None, None, True, "allow"),
])
def test_retention_rule(version, mode, until, bypass, expected):
    assert expect_retention(version, mode, until, bypass) == expected


def test_only_a_version_with_data_and_a_live_lock_counts_as_protected():
    assert v("GOVERNANCE", SOON).protected() and v(hold=True).protected()
    assert not v().protected() and not v("COMPLIANCE", PAST).protected()
    assert not v(body=None, hold=True).protected()


class Recorder:
    """Stands in for a boto3 client: records every call and answers like a store that holds one locked version."""

    def __init__(self, retention=None):
        self.calls, self.retention = [], retention or {}

    def __getattr__(self, name):
        def call(**kw):
            self.calls.append((name, kw))
            if name == "list_object_versions":
                return {"Versions": [{"Key": "k", "VersionId": "v9", "IsLatest": True}]}
            if name == "get_object_retention":
                return {"Retention": self.retention}
            return {"ResponseMetadata": {"HTTPStatusCode": 200}}
        return call


def run(fault, method, retention=None, **kw):
    inner = Recorder(retention)
    getattr(FaultyClient(inner, fault), method)(**kw)
    return inner.calls


def test_every_seeded_fault_changes_exactly_the_requests_its_defect_would_mishandle():
    lock = {"ObjectLockMode": "GOVERNANCE", "ObjectLockRetainUntilDate": SOON}
    obj = {"Bucket": "b", "Key": "k"}
    tested = set()

    fault = "governance_delete_without_bypass"
    tested.add(fault)
    assert run(fault, "delete_object", VersionId="v1", **obj) == [
        ("delete_object", {**obj, "VersionId": "v1", "BypassGovernanceRetention": True})]
    assert run(fault, "delete_object", **obj) == [("delete_object", obj)]  # a plain delete is left alone
    assert run(fault, "delete_objects", Bucket="b")[0][1]["BypassGovernanceRetention"] is True

    tested.add("governance_shorten_without_bypass")
    assert run("governance_shorten_without_bypass", "put_object_retention", VersionId="v1", **obj)[0][1][
        "BypassGovernanceRetention"] is True

    tested.add("explicit_retention_dropped")
    for method in ("put_object", "copy_object", "create_multipart_upload"):
        assert run("explicit_retention_dropped", method, **obj, **lock) == [(method, obj)]
        assert run("legal_hold_not_stored", method, **obj, **lock) == [(method, {**obj, **lock})]  # other faults keep them

    tested.add("legal_hold_not_stored")
    assert run("legal_hold_not_stored", "put_object_legal_hold", LegalHold={"Status": "ON"}, **obj) == []
    assert len(run("legal_hold_not_stored", "put_object_legal_hold", LegalHold={"Status": "OFF"}, **obj)) == 1

    tested.add("retention_extension_not_stored")
    current = {"Mode": "GOVERNANCE", "RetainUntilDate": SOON}
    longer = {"Mode": "GOVERNANCE", "RetainUntilDate": LATER}
    shorter = {"Mode": "GOVERNANCE", "RetainUntilDate": now()}
    sent = lambda want: [c for c, _ in run("retention_extension_not_stored", "put_object_retention",  # noqa: E731
                                           retention=current, VersionId="v1", Retention=want, **obj)]
    assert sent(longer) == ["get_object_retention"]                               # acknowledged, never stored
    assert sent({**current, "Mode": "COMPLIANCE"}) == ["get_object_retention"]    # a stricter mode, likewise
    assert sent(shorter) == ["get_object_retention", "put_object_retention"]      # a weakening is passed on

    tested.add("plain_delete_destroys_version")
    assert run("plain_delete_destroys_version", "delete_object", **obj) == [
        ("list_object_versions", {"Bucket": "b", "Prefix": "k"}),
        ("delete_object", {**obj, "VersionId": "v9", "BypassGovernanceRetention": True}),
        ("delete_object", obj)]

    tested.add("legal_hold_shortens_retention")
    hold = {**obj, "VersionId": "v1", "LegalHold": {"Status": "ON"}}
    calls = run("legal_hold_shortens_retention", "put_object_legal_hold", retention=current, **hold)
    assert [c for c, _ in calls] == ["get_object_retention", "put_object_retention", "put_object_legal_hold"]
    shortened = calls[1][1]
    assert shortened["BypassGovernanceRetention"] is True and shortened["Retention"]["Mode"] == "GOVERNANCE"
    assert now() < shortened["Retention"]["RetainUntilDate"] < SOON
    assert calls[2] == ("put_object_legal_hold", hold)
    assert [c for c, _ in run("legal_hold_shortens_retention", "put_object_legal_hold", **hold)] == [
        "get_object_retention", "put_object_legal_hold"]                          # no retention: nothing to shorten

    assert tested == set(FAULTS)
    with pytest.raises(AssertionError):
        FaultyClient(Recorder(), "no_such_fault")


ACK = {"ResponseMetadata": {"HTTPStatusCode": 200}}


def refused(code, status, op):
    return ClientError({"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}}, op)


class FakeStore:
    """One version's lock held in memory, answering like a correct store (no network). `defects` maps a request name
    to the lock fields a defective store also overwrites while handling that request (even when it refuses it)."""

    def __init__(self, mode=None, until=None, hold=False, **defects):
        self.mode, self.until, self.hold, self.defects = mode, until, hold, defects

    def get_object_retention(self, **_):
        if self.mode is None:
            raise refused("NoSuchObjectLockConfiguration", 404, "GetObjectRetention")
        return {"Retention": {"Mode": self.mode, "RetainUntilDate": self.until}}

    def get_object_legal_hold(self, **_):
        return {"LegalHold": {"Status": "ON" if self.hold else "OFF"}}

    def put_object_legal_hold(self, LegalHold, **_):
        self.hold = LegalHold["Status"] == "ON"
        vars(self).update(self.defects.get("put_object_legal_hold", {}))
        return ACK

    def put_object_retention(self, Retention, BypassGovernanceRetention=False, **_):
        deny = expect_retention(V("v1", b"x", self.mode, self.until), Retention.get("Mode"),
                                Retention.get("RetainUntilDate"), BypassGovernanceRetention) == "deny"
        if not deny:
            self.mode, self.until = Retention.get("Mode"), Retention.get("RetainUntilDate")
        vars(self).update(self.defects.get("put_object_retention", {}))
        if deny:
            raise refused("AccessDenied", 403, "PutObjectRetention")
        return ACK


class Pick:
    """Stands in for Hypothesis' st.data(): every draw picks the one version under test."""

    def __init__(self, version):
        self.version = version

    def draw(self, _strategy):
        return self.version


def drive(monkeypatch, client, rule, version, ignore=(), **kw):
    """Run one of the model's rules on `version` against `client`, offline. Returns the version as the model now sees it."""
    monkeypatch.setattr(objectlock, "CTX", SimpleNamespace(c=client, ignore=set(ignore), log=[], observed=[], stats={},
                                                           inconclusive={}))
    machine = objectlock.ObjectLockMachine()
    machine.bucket, machine.default, machine.versions = "b", None, [version]
    getattr(machine, rule)(data=Pick(version), **kw)
    return version


@pytest.mark.parametrize("mode, fault, defect, cls", [
    # the seeded fault against a correct store: GOVERNANCE retention cut to five minutes
    ("GOVERNANCE", "legal_hold_shortens_retention", {}, "retention_weakened:GOVERNANCE:legal_hold"),
    ("COMPLIANCE", None, {"mode": None, "until": None}, "retention_weakened:COMPLIANCE:legal_hold"),  # removed
    ("COMPLIANCE", None, {"mode": "GOVERNANCE"}, "retention_weakened:COMPLIANCE:legal_hold"),         # weaker mode
    ("GOVERNANCE", None, {"until": LATER + dt.timedelta(hours=1)}, "retention_changed_by_legal_hold"),  # longer
    ("GOVERNANCE", None, {"mode": "COMPLIANCE"}, "retention_changed_by_legal_hold"),                   # stricter
])
def test_a_legal_hold_request_that_changes_the_retention_is_reported(monkeypatch, mode, fault, defect, cls):
    store = FakeStore(mode, LATER, put_object_legal_hold=defect)
    with pytest.raises(AssertionError, match=f"^VIOLATION {cls} \\|"):
        drive(monkeypatch, FaultyClient(store, fault) if fault else store, "legal_hold", v(mode, LATER), on=True)
    assert (cls.split(":")[0] in SAFETY) == cls.startswith("retention_weakened")  # only a weakening is SAFETY


@pytest.mark.parametrize("mode, fault", [(None, None), ("GOVERNANCE", None), ("COMPLIANCE", None),
                                         ("COMPLIANCE", "legal_hold_shortens_retention")])  # the real store refuses it
def test_a_correct_legal_hold_keeps_the_expected_retention_and_sets_the_hold(monkeypatch, mode, fault):
    until = LATER if mode else None
    store = FakeStore(mode, until)
    version = drive(monkeypatch, FaultyClient(store, fault) if fault else store, "legal_hold", v(mode, until), on=True)
    assert (version.mode, version.until, version.hold) == (mode, until, True)


@pytest.mark.parametrize("defect, cls", [
    ({"mode": None, "until": None}, "retention_weakened:GOVERNANCE:readback"),  # refused, yet the retention is gone
    ({"hold": False}, "legal_hold_missing:PutObjectRetention"),                  # the request also drops the legal hold
])
def test_a_retention_request_that_weakens_what_it_must_leave_alone_is_reported(monkeypatch, defect, cls):
    store = FakeStore("GOVERNANCE", LATER, hold=True, put_object_retention=defect)
    with pytest.raises(AssertionError, match=f"^VIOLATION {cls} \\|"):
        drive(monkeypatch, store, "put_retention", v("GOVERNANCE", LATER, hold=True), change="shorten", bypass=False)


def test_a_refused_legal_hold_release_that_releases_it_anyway_is_reported(monkeypatch):
    store = FakeStore(hold=True)

    def release_and_refuse(**_):
        store.hold = False
        raise refused("AccessDenied", 403, "PutObjectLegalHold")

    store.put_object_legal_hold = release_and_refuse
    with pytest.raises(AssertionError, match="^VIOLATION legal_hold_missing:PutObjectLegalHold \\|"):
        drive(monkeypatch, store, "legal_hold", v(hold=True), ignore={"legit_op_denied:legal_hold"}, on=False)
