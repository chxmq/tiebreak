"""The logic of the Object Lock race experiment, offline: the counting of rounds, the sequential control's verdict,
the classification of one race and the search for a version that reads back under another id.

A small in-memory S3 stands in for the store (no network, no store process); `timed_pair` is replaced by a stand-in that
calls the two requests one after the other, so each test fixes which request lands first.
"""

import copy
import datetime as dt
import io
import itertools
from types import SimpleNamespace

import pytest
from botocore.exceptions import ClientError

from tiebreak.experiments import object_lock_races as olr

PROTECT = ("hold", "retention", "governance")
UPLOAD = ("default_compliance", "explicit_compliance", "legal_hold", "plain_versioned")


def err(status, code, op="Op"):
    return ClientError({"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}}, op)


class Fake:
    """Versioned bucket with Object Lock. The flags switch on one defect at a time.

    honor_lock=False        a locked version can be deleted
    lock_needs_version=False  a lock request for a version that does not exist is acknowledged
    delete_removes=False    a delete of a version is acknowledged and changes nothing
    ghost_delete=True       a refused delete of a locked version removes it all the same
    plain_delete_removes    a delete without VersionId (should add a marker) removes the key's versions
    refuse                  status and code of a refusal
    """

    def __init__(self, honor_lock=True, lock_needs_version=True, delete_removes=True, ghost_delete=False,
                 plain_delete_removes=False, refuse=(403, "AccessDenied")):
        self.__dict__.update(locals())
        del self.__dict__["self"]
        self.name, self.root = "fake", self  # views read after_put and list_delay from the root
        self.vers, self.mode, self.calls, self.fail = {}, {}, [], {}  # (bucket, key, vid) -> bytes; vid -> lock mode
        self.ids = itertools.count(1)
        self.after_put = None   # fn(fake, kwargs, vid) run after a race upload; may return the response to give
        self.list_delay = 0     # the first n listings come back empty

    def view(self, name):
        """Another client of the same store (shares all state; calls are recorded under `name`)."""
        v = copy.copy(self)
        v.name = name
        return v

    def _do(self, op, kw):
        self.calls.append((self.name, op, kw))
        q = self.fail.get(op)
        if q and (e := q.pop(0)):
            raise e

    def of(self, op, who=None):
        return [kw for n, o, kw in self.calls if o == op and who in (None, n)]

    def put_object(self, **kw):
        self._do("put_object", kw)
        vid = f"v{next(self.ids)}"
        self.vers[(kw["Bucket"], kw["Key"], vid)] = kw["Body"]
        if kw.get("ObjectLockMode"):
            self.mode[vid] = kw["ObjectLockMode"]
        elif kw.get("ObjectLockLegalHoldStatus") == "ON":
            self.mode[vid] = "hold"
        resp = {"VersionId": vid}
        if self.root.after_put and kw["Body"] != b"v0":  # b"v0" is the setup upload
            given = self.root.after_put(self, kw, vid)
            resp = resp if given is None else given
        return resp

    def delete_object(self, **kw):
        self._do("delete_object", kw)
        bk, key, vid = kw["Bucket"], kw["Key"], kw.get("VersionId")
        if vid is None:
            if self.plain_delete_removes:
                for k in [k for k in self.vers if k[:2] == (bk, key)]:
                    del self.vers[k]
            return {}
        if (bk, key, vid) not in self.vers:
            raise err(404, "NoSuchVersion", "DeleteObject")
        mode = self.mode.get(vid)
        if self.honor_lock and mode and not (mode == "GOVERNANCE" and kw.get("BypassGovernanceRetention")):
            if self.ghost_delete:
                del self.vers[(bk, key, vid)]
            raise err(*self.refuse, "DeleteObject")
        if self.delete_removes:
            del self.vers[(bk, key, vid)]
        return {}

    def _lock(self, op, kw, mode):
        self._do(op, kw)
        k = (kw["Bucket"], kw["Key"], kw["VersionId"])
        if k not in self.vers and self.lock_needs_version:
            raise err(404, "NoSuchVersion", op)
        self.mode[kw["VersionId"]] = mode
        return {}

    def put_object_legal_hold(self, **kw):
        return self._lock("put_object_legal_hold", kw, "hold")

    def put_object_retention(self, **kw):
        return self._lock("put_object_retention", kw, kw["Retention"]["Mode"])

    def get_object(self, **kw):
        self._do("get_object", kw)
        try:
            return {"Body": io.BytesIO(self.vers[(kw["Bucket"], kw["Key"], kw["VersionId"])])}
        except KeyError:
            raise err(404, "NoSuchVersion", "GetObject") from None

    def list_object_versions(self, **kw):
        self._do("list_object_versions", kw)
        if len(self.of("list_object_versions")) <= self.root.list_delay:
            return {}
        return {"Versions": [{"Key": k, "VersionId": v} for b, k, v in self.vers
                             if b == kw["Bucket"] and k.startswith(kw["Prefix"])]}

    def head_bucket(self, **kw):
        self._do("head_bucket", kw)

    def create_bucket(self, **kw):
        self._do("create_bucket", kw)

    def put_object_lock_configuration(self, **kw):
        self._do("put_object_lock_configuration", kw)

    def put_bucket_versioning(self, **kw):
        self._do("put_bucket_versioning", kw)


@pytest.fixture
def pair_log(monkeypatch):
    """timed_pair that runs the two calls in order (b first when the gap is negative) and returns fixed timings."""
    log = []

    def fake_pair(a, b, fa, fb, gap):
        log.append((a, b, gap))
        if gap < 0:
            rb = fb()
            ra = fa()
        else:
            ra = fa()
            rb = fb()
        return ra, rb, {"gap_ms": gap + 0.25, "gap_err_ms": 0.1, "latency_a_ms": 1.5, "latency_b_ms": 2.5}

    monkeypatch.setattr(olr, "timed_pair", fake_pair)
    monkeypatch.setattr(olr, "time", SimpleNamespace(sleep=lambda s: None))
    return log


def make_lab(**flags):
    store = Fake(**flags)
    lab = object.__new__(olr.Lab)
    lab.a, lab.b, lab.c = store.view("a"), store.view("b"), store.view("c")
    lab.locked, lab.default, lab.plain = "locked", "default", "plain"
    return lab, store


# ------------------------------------------------------------------------------------------------ counting rows
def prow(lock, delete, after, gap=0.0, nominal=0.0):
    return {"gap_nominal_ms": nominal, "gap_ms": gap, "lock": lock, "delete": delete, "after": after}


def test_summarize_protect_tells_the_two_false_acknowledgements_apart():
    rows = [
        prow("ok", "ok", "lost", 0.5),                                  # lock acknowledged, version deleted
        prow("ok", "ok", "lost", 1.5),
        prow("ok", "ok", "present", 1.0),                               # delete acknowledged, version survived
        prow("ok", "error:403:AccessDenied", "present", None),          # the correct outcome, lock first
        prow("error:404:NoSuchVersion", "ok", "lost", 2.0),             # the correct outcome, delete first
        prow("ok", "ok", "read_error:503:SlowDown", 1.0),               # both ok, state unknown: neither kind
        prow("ok", "ok", "wrong_bytes", 1.0),
    ]
    s = olr.summarize_protect(rows)
    assert s["rounds"] == 7 and s["both_ok"] == 5
    assert s["lock_ok_version_gone"] == 2
    assert s["delete_ok_version_present"] == 1  # a delete acknowledged while the version survives is not a violation
    assert s["codes"] == {"error:404:NoSuchVersion/ok": 1, "ok/error:403:AccessDenied": 1, "ok/ok": 5}
    assert list(s["codes"]) == sorted(s["codes"])
    assert s["realised_gap_ms"]["n"] == 6 and s["realised_gap_ms"]["median"] == 1.0  # the None gap is left out


def test_summarize_protect_correct_store_and_empty_input():
    ok = olr.summarize_protect([prow("ok", "error:403:AccessDenied", "present"),
                                prow("error:404:NoSuchVersion", "ok", "lost")])
    assert (ok["both_ok"], ok["lock_ok_version_gone"], ok["delete_ok_version_present"]) == (0, 0, 0)
    empty = olr.summarize_protect([])
    assert empty["rounds"] == 0 and empty["codes"] == {} and empty["realised_gap_ms"] is None


def urow(outcome, gap=0.0, nominal=0.0, **extra):
    r = {"gap_nominal_ms": nominal, "outcome": outcome, **extra}
    if outcome != "setup_failed":  # a round that failed in setup never measured a gap
        r["gap_ms"] = gap
    return r


def test_summarize_upload_counts_every_outcome_and_checks_only_the_read_ones():
    rows = ([urow("present", 1.0)] * 3 + [urow("id_mismatch", 2.0), urow("unreachable", 3.0), urow("wrong_bytes", 4.0),
            urow("put_failed", None), urow("no_version_id", 5.0), urow("setup_failed"),
            urow("read_error:503:SlowDown"), urow("read_error:ReadTimeoutError")])
    s = olr.summarize_upload(rows)
    assert s == {"rounds": 11, "checked": 6, "present": 3, "id_mismatch": 1, "unreachable": 1, "wrong_bytes": 1,
                 "put_failed": 1, "no_version_id": 1, "setup_failed": 1, "read_errors": 2,
                 "realised_gap_ms": s["realised_gap_ms"]}
    assert s["realised_gap_ms"]["n"] == 9  # no gap from the setup_failed row (key absent) nor from the None
    assert olr.summarize_upload([])["realised_gap_ms"] is None


def test_by_gap_groups_rows_by_nominal_gap_in_numeric_order():
    rows = [prow("ok", "ok", "lost", nominal=g) for g in (10.0, 2.0, -0.5, 2.0, 0.0)]
    assert list(olr.by_gap(rows, len)) == ["-0.5", "0.0", "2.0", "10.0"]  # not "-0.5", "0.0", "10.0", "2.0"
    assert olr.by_gap(rows, len) == {"-0.5": 1, "0.0": 1, "2.0": 2, "10.0": 1}
    per = olr.by_gap(rows + [prow("ok", "error:403:AccessDenied", "present", nominal=2.0)], olr.summarize_protect)
    assert per["2.0"]["rounds"] == 3 and per["2.0"]["both_ok"] == 2 and per["10.0"]["rounds"] == 1
    assert olr.by_gap([], len) == {}


# ---------------------------------------------------------------------------------------------------- on_disk
def test_on_disk_counts_each_payload_once_and_only_under_data(tmp_path):
    a, b, c = "ism-olr-payload-aaaa", "ism-olr-payload-bbbb", "ism-olr-payload-cccc"
    data = tmp_path / "data"
    (data / "bucket" / "deep").mkdir(parents=True)
    (data / "bucket" / "f1").write_bytes(b"\x00\x01" + a.encode() + b"\xff" + b.encode())  # two payloads in one file
    (data / "bucket" / "deep" / "f2").write_bytes(a.encode())                              # a second copy of a
    (data / "bucket" / "deep" / "f3").write_bytes(b"nothing here")
    (tmp_path / "meta.bin").write_bytes(c.encode())                                         # outside data/
    (data / "dangling").symlink_to(tmp_path / "missing")                                    # unreadable: skipped
    assert olr.on_disk(str(tmp_path), [a, b, c]) == 2
    assert olr.on_disk(str(tmp_path), [a]) == 1
    assert olr.on_disk(str(tmp_path), [c]) == 0
    assert olr.on_disk(str(tmp_path), []) == 0
    assert olr.on_disk(str(tmp_path / "no-such-store"), [a]) == 0


# ------------------------------------------------------------------------------------------------ Lab.__init__
def test_init_makes_the_three_buckets_and_warms_every_connection(monkeypatch):
    made = []

    def mk(ep, expect_continue=True):
        c = Fake()
        c.calls = []
        made.append((c, expect_continue))
        return c

    monkeypatch.setattr(olr, "make_client", mk)
    lab = olr.Lab("endpoint")
    assert [e for _, e in made] == [False, False, True]  # uploads/locks and deletes send no Expect: 100-continue
    assert (lab.a, lab.b, lab.c) == tuple(c for c, _ in made)
    created = {kw["Bucket"]: kw for kw in lab.c.of("create_bucket")}
    assert set(created) == {lab.locked, lab.default, lab.plain}
    assert created[lab.locked]["ObjectLockEnabledForBucket"] and created[lab.default]["ObjectLockEnabledForBucket"]
    assert "ObjectLockEnabledForBucket" not in created[lab.plain]
    cfg, = lab.c.of("put_object_lock_configuration")
    assert cfg["Bucket"] == lab.default
    assert cfg["ObjectLockConfiguration"]["Rule"]["DefaultRetention"] == {"Mode": "COMPLIANCE", "Days": 1}
    ver, = lab.c.of("put_bucket_versioning")
    assert ver["Bucket"] == lab.plain and ver["VersioningConfiguration"] == {"Status": "Enabled"}
    for cl in (lab.a, lab.b, lab.c):  # no round pays for a TCP connect
        assert sorted(kw["Bucket"] for kw in cl.of("head_bucket")) == sorted(created)


# ------------------------------------------------------------------------------------- protect: sequential control
@pytest.mark.parametrize("kind", PROTECT)
def test_protect_sequential_accepts_a_store_that_refuses_the_second_request(kind):
    lab, _ = make_lab()
    out = lab.protect_sequential(kind, 3)
    assert out["delete_then_lock"] == {"ok then error:404:NoSuchVersion; version lost": 3}
    assert out["lock_then_delete"] == {"ok then error:403:AccessDenied; version present": 3}
    assert out["correct"] is True


@pytest.mark.parametrize("flags, order, label", [
    ({"honor_lock": False}, "lock_then_delete", "ok then ok; version lost"),            # the lock does not protect
    ({"lock_needs_version": False}, "delete_then_lock", "ok then ok; version lost"),    # lock on a deleted version
    ({"delete_removes": False}, "delete_then_lock", "ok then ok; version present"),     # delete without effect
    ({"ghost_delete": True}, "lock_then_delete", "ok then error:403:AccessDenied; version lost"),  # refused yet gone
])
def test_protect_sequential_flags_each_broken_behaviour(flags, order, label):
    lab, _ = make_lab(**flags)
    out = lab.protect_sequential("hold", 2)
    assert out[order] == {label: 2}
    assert out["correct"] is False


def test_protect_sequential_accepts_any_refusal_code():
    lab, _ = make_lab(refuse=(400, "InvalidRequest"))
    out = lab.protect_sequential("retention", 2)
    assert out["lock_then_delete"] == {"ok then error:400:InvalidRequest; version present": 2}
    assert out["correct"] is True


def test_protect_sequential_is_not_correct_when_the_first_request_fails():
    lab, store = make_lab()
    store.fail["delete_object"] = [err(503, "SlowDown")]  # the first delete of the first order is not answered
    out = lab.protect_sequential("hold", 1)
    assert out["delete_then_lock"] == {"error:503:SlowDown then ok; version present": 1}
    assert out["correct"] is False


# --------------------------------------------------------------------------------------------- protect: one race
@pytest.mark.parametrize("kind", PROTECT)
def test_protect_round_correct_store_lock_first_and_delete_first(kind, pair_log):
    lab, store = make_lab()
    r = lab.protect_round(kind, 1.0)  # the lock request is released first
    assert r == {"gap_nominal_ms": 1.0, "gap_ms": 1.25, "gap_err_ms": 0.1, "latency_lock_ms": 1.5,
                 "latency_delete_ms": 2.5, "lock": "ok", "delete": "error:403:AccessDenied", "after": "present"}
    assert pair_log[0][:2] == (lab.a, lab.b) and pair_log[0][2] == 1.0
    r = lab.protect_round(kind, -0.5)  # the delete is released first
    assert (r["lock"], r["delete"], r["after"]) == ("error:404:NoSuchVersion", "ok", "lost")
    assert r["gap_nominal_ms"] == -0.5 and r["gap_ms"] == -0.25
    # lock and delete go out on the clients made for them, the check on the setup client
    assert {n for n, o, _ in store.calls if o in ("put_object_legal_hold", "put_object_retention")} == {"a"}
    assert {n for n, o, _ in store.calls if o == "delete_object"} == {"b"}
    assert {n for n, o, _ in store.calls if o == "get_object"} == {"c"}


@pytest.mark.parametrize("kind", PROTECT)
def test_protect_round_sends_the_requests_the_experiment_describes(kind, pair_log):
    lab, store = make_lab()
    before = dt.datetime.now(dt.timezone.utc)
    lab.protect_round(kind, 0.0)
    put, = store.of("put_object")
    dele, = store.of("delete_object")
    assert put["Bucket"] == dele["Bucket"] == lab.locked and dele["VersionId"] == "v1"
    assert (put.get("ObjectLockMode") == "GOVERNANCE") == (kind == "governance")
    assert dele.get("BypassGovernanceRetention", False) is (kind == "governance")
    if kind == "hold":
        hold, = store.of("put_object_legal_hold")
        assert hold["LegalHold"] == {"Status": "ON"} and hold["VersionId"] == "v1" and not store.of("put_object_retention")
        return
    ret, = store.of("put_object_retention")
    assert ret["Retention"]["Mode"] == "COMPLIANCE" and ret["VersionId"] == "v1"
    assert ret.get("BypassGovernanceRetention", False) is (kind == "governance")
    day = dt.timedelta(hours=23)
    if kind == "governance":  # COMPLIANCE over GOVERNANCE must extend the retention, not shorten it
        assert ret["Retention"]["RetainUntilDate"] > put["ObjectLockRetainUntilDate"] + day
    else:
        assert ret["Retention"]["RetainUntilDate"] > before + day


def test_protect_round_marks_a_lock_acknowledged_on_a_deleted_version(pair_log):
    lab, _ = make_lab(honor_lock=False)
    r = lab.protect_round("retention", 0.5)
    assert (r["lock"], r["delete"], r["after"]) == ("ok", "ok", "lost")
    s = olr.summarize_protect([r])
    assert (s["both_ok"], s["lock_ok_version_gone"], s["delete_ok_version_present"]) == (1, 1, 0)


def test_protect_round_marks_a_delete_acknowledged_without_effect_as_such(pair_log):
    lab, _ = make_lab(delete_removes=False)
    r = lab.protect_round("hold", -0.5)  # delete first: acknowledged, nothing removed; the lock then finds the version
    assert (r["lock"], r["delete"], r["after"]) == ("ok", "ok", "present")
    s = olr.summarize_protect([r])
    assert (s["both_ok"], s["lock_ok_version_gone"], s["delete_ok_version_present"]) == (1, 0, 1)


def test_protect_round_records_a_failed_request_by_code_not_as_ok(pair_log):
    lab, store = make_lab()
    store.fail["put_object_legal_hold"] = [err(503, "SlowDown")]
    r = lab.protect_round("hold", 0.0)
    assert r["lock"] == "error:503:SlowDown" and r["delete"] == "ok" and r["after"] == "lost"


# ------------------------------------------------------------------------------------- upload: sequential control
@pytest.mark.parametrize("config, bucket", [("default_compliance", "default"), ("explicit_compliance", "locked"),
                                            ("legal_hold", "locked"), ("plain_versioned", "plain")])
def test_upload_sequential_correct_store_and_the_requests_sent(config, bucket):
    lab, store = make_lab()
    out = lab.upload_sequential(config, 3)
    assert out == {"outcomes": {"delete ok; version present": 3}, "correct": True}
    puts, dels = store.of("put_object"), store.of("delete_object")
    assert len(puts) == len(dels) == 3
    assert all(p["Bucket"] == bucket for p in puts) and all(d["Bucket"] == bucket for d in dels)
    assert all("VersionId" not in d for d in dels)  # a plain delete of the key, not of the version
    assert all(("ObjectLockMode" in p) == (config == "explicit_compliance") for p in puts)
    assert all(p.get("ObjectLockMode") in (None, "COMPLIANCE") for p in puts)
    assert all(("ObjectLockLegalHoldStatus" in p) == (config == "legal_hold") for p in puts)


def test_upload_sequential_flags_a_plain_delete_that_removes_the_version():
    lab, _ = make_lab(plain_delete_removes=True)
    out = lab.upload_sequential("plain_versioned", 2)
    assert out == {"outcomes": {"delete ok; version lost": 2}, "correct": False}


def test_upload_sequential_judges_the_version_not_the_delete_answer():
    lab, store = make_lab()
    store.fail["delete_object"] = [err(403, "AccessDenied")] * 2
    out = lab.upload_sequential("legal_hold", 2)
    assert out == {"outcomes": {"delete error:403:AccessDenied; version present": 2}, "correct": True}


# ----------------------------------------------------------------------------------------------- upload: one race
def moved_to(vid_new, suffix=""):
    def hook(fake, kw, vid):  # the store keeps the bytes under another id (and maybe key) than it acknowledged
        fake.vers[(kw["Bucket"], kw["Key"] + suffix, vid_new)] = fake.vers.pop((kw["Bucket"], kw["Key"], vid))
    return hook


def test_upload_round_present_records_both_answers_and_timings(pair_log):
    lab, store = make_lab()
    r = lab.upload_round("plain_versioned", 2.0)
    assert r == {"gap_nominal_ms": 2.0, "gap_ms": 2.25, "gap_err_ms": 0.1, "latency_put_ms": 1.5,
                 "latency_delete_ms": 2.5, "put": "ok", "delete": "ok", "outcome": "present"}
    assert pair_log[0][:2] == (lab.a, lab.b)
    setup, race = store.of("put_object")
    assert setup["Body"] == b"v0" and race["Body"].startswith(b"ism-olr-payload-") and race["Key"] == setup["Key"]
    assert store.of("put_object", "c") == [setup] and store.of("put_object", "a") == [race]
    assert store.of("delete_object", "b")[0].get("VersionId") is None  # the race deletes the key, not a version
    assert not store.of("list_object_versions")  # the search runs only for a version that does not read back


@pytest.mark.parametrize("config", UPLOAD)
def test_upload_round_uses_the_bucket_and_headers_of_its_config(config, pair_log):
    lab, store = make_lab()
    lab.upload_round(config, 0.0)
    bucket = {"default_compliance": "default", "plain_versioned": "plain"}.get(config, "locked")
    for p in store.of("put_object"):  # the setup upload and the raced upload alike
        assert p["Bucket"] == bucket
        assert p.get("ObjectLockMode") == ("COMPLIANCE" if config == "explicit_compliance" else None)
        assert p.get("ObjectLockLegalHoldStatus") == ("ON" if config == "legal_hold" else None)


def test_upload_round_setup_failure_races_nothing(pair_log):
    lab, store = make_lab()
    store.fail["put_object"] = [err(503, "SlowDown")]
    assert lab.upload_round("plain_versioned", 1.0) == {"gap_nominal_ms": 1.0, "outcome": "setup_failed",
                                                        "setup": "error:503:SlowDown"}
    assert pair_log == [] and len(store.of("put_object")) == 1


def test_upload_round_put_failed_is_not_checked(pair_log):
    lab, store = make_lab()
    store.fail["put_object"] = [None, err(500, "InternalError")]  # setup ok, raced upload fails
    r = lab.upload_round("plain_versioned", 0.5)
    assert (r["outcome"], r["put"], r["delete"]) == ("put_failed", "error:500:InternalError", "ok")
    assert r["gap_ms"] == 0.75 and not store.of("get_object")


@pytest.mark.parametrize("resp", [{}, {"VersionId": "null"}, {"VersionId": ""}])
def test_upload_round_without_a_real_version_id_is_no_version_id(resp, pair_log):
    lab, store = make_lab()
    store.after_put = lambda *_: resp
    r = lab.upload_round("plain_versioned", 0.0)
    assert r["outcome"] == "no_version_id" and r["put"] == "ok" and not store.of("get_object")


def test_upload_round_wrong_bytes_and_read_error_pass_through_without_a_search(pair_log):
    lab, store = make_lab()
    store.after_put = lambda f, kw, vid: f.vers.__setitem__((kw["Bucket"], kw["Key"], vid), b"other") or None
    assert lab.upload_round("plain_versioned", 0.0)["outcome"] == "wrong_bytes"
    lab, store = make_lab()
    store.fail["get_object"] = [err(503, "SlowDown")]
    assert lab.upload_round("plain_versioned", 0.0)["outcome"] == "read_error:503:SlowDown"
    assert not store.of("list_object_versions")


def test_upload_round_finds_the_bytes_under_another_id(pair_log):
    lab, store = make_lab()
    store.after_put = moved_to("other-id")
    r = lab.upload_round("plain_versioned", 0.0)
    assert r["outcome"] == "id_mismatch" and "payload" not in r
    assert len(store.of("list_object_versions")) == 1  # stops at the first listing that shows it


def test_upload_round_id_mismatch_is_found_when_a_later_listing_shows_it(pair_log):
    lab, store = make_lab()
    store.after_put = moved_to("other-id")
    store.list_delay = 2  # listings 1 and 2 are empty, the third shows the version
    assert lab.upload_round("plain_versioned", 0.0)["outcome"] == "id_mismatch"
    assert len(store.of("list_object_versions")) == 3


def test_upload_round_unreachable_keeps_the_payload_and_gives_up_after_three_listings(pair_log):
    lab, store = make_lab()
    store.after_put = lambda f, kw, vid: f.vers.pop((kw["Bucket"], kw["Key"], vid)) and None  # the bytes are gone
    r = lab.upload_round("plain_versioned", 0.0)
    assert r["outcome"] == "unreachable" and r["put"] == "ok"
    assert r["payload"] == store.of("put_object", "a")[0]["Body"].decode()  # kept, to be searched for in the files
    assert len(store.of("list_object_versions")) == 3
    assert list(store.vers.values()) == [b"v0"]  # the setup version is listed under another id: other bytes, no match


def test_upload_round_ignores_the_bytes_of_another_key(pair_log):
    lab, store = make_lab()
    store.after_put = moved_to("other-id", suffix="-x")  # same prefix, other key
    r = lab.upload_round("plain_versioned", 0.0)
    assert r["outcome"] == "unreachable" and "payload" in r


def test_upload_round_a_listed_version_with_other_bytes_is_not_an_id_mismatch(pair_log):
    lab, store = make_lab()

    def hook(f, kw, vid):
        f.vers[(kw["Bucket"], kw["Key"], "other-id")] = b"not the payload"
        del f.vers[(kw["Bucket"], kw["Key"], vid)]

    store.after_put = hook
    assert lab.upload_round("plain_versioned", 0.0)["outcome"] == "unreachable"
