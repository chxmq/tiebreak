"""The delete-vs-put experiment, offline: the sequential control (correct store, store that ignores If-Match on
deletes) and the classification of one race. A tiny in-memory store stands in for S3; `timed_pair` is replaced by a
stand-in that calls the two requests one after the other, so each test fixes which request lands first."""

import io

import pytest
from botocore.exceptions import ClientError

from tiebreak.experiments import delete_vs_put as dvp


class Fake:
    def __init__(self, honor_if_match=True):
        self.honor, self.d, self.n = honor_if_match, {}, 0

    def put_object(self, Bucket, Key, Body):
        self.n += 1
        self.d[Key] = (Body, f'"e{self.n}"')
        return {"ETag": self.d[Key][1]}

    def get_object(self, Bucket, Key):
        if Key not in self.d:
            raise ClientError({"Error": {"Code": "NoSuchKey"}, "ResponseMetadata": {"HTTPStatusCode": 404}}, "Get")
        return {"Body": io.BytesIO(self.d[Key][0])}

    def delete_object(self, Bucket, Key, IfMatch=None):
        if self.honor and IfMatch and Key in self.d and self.d[Key][1] != IfMatch:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}, "ResponseMetadata": {"HTTPStatusCode": 412}},
                              "Delete")
        self.d.pop(Key, None)
        return {}


@pytest.fixture
def order(monkeypatch):
    """timed_pair running the put (a) and the delete (b) in order: put first when gap >= 0, delete first otherwise."""
    def fake_pair(a, b, fa, fb, gap):
        if gap < 0:
            rb, ra = fb(), fa()
        else:
            ra, rb = fa(), fb()
        return ra, rb, {"gap_ms": gap, "gap_err_ms": 0.1}
    monkeypatch.setattr(dvp, "timed_pair", fake_pair)


def test_sequential_control_passes_on_a_correct_store():
    seq = dvp.sequential(Fake(), "b")
    assert seq == {"stale_delete": "lose", "after_stale_delete": "v2", "current_delete": "ok", "correct": True}
    assert "label" not in dvp.summarize([], seq)


def test_sequential_control_fails_on_a_store_that_ignores_if_match():
    seq = dvp.sequential(Fake(honor_if_match=False), "b")
    assert seq["stale_delete"] == "ok" and seq["after_stale_delete"] != "v2" and seq["correct"] is False
    assert dvp.summarize([], seq)["label"] == dvp.CONTROL_FAILED
    assert "label" not in dvp.summarize([], {"correct": None, "error": "x"})  # an errored control does not label


@pytest.mark.parametrize("gap, outcome", [(-1.0, ("ok", "ok")), (1.0, ("ok", "lose"))])
def test_race_round_correct_store_is_not_a_violation(order, gap, outcome):
    f = Fake()
    r = dvp.race_round(f, f, f, "b", gap)
    assert (r["put"], r["delete"]) == outcome and r["after"] == "v2" and not r["violation"]


def test_race_round_counts_both_ok_with_the_key_gone_as_a_violation(order):
    f = Fake(honor_if_match=False)  # put lands first, the stale delete is applied anyway
    r = dvp.race_round(f, f, f, "b", 1.0)
    assert (r["put"], r["delete"]) == ("ok", "ok") and r["after"] != "v2" and r["violation"]
    s = dvp.summarize([r], dvp.sequential(f, "b"))
    assert s["violations"] == 1 and s["both_ok"] == 1 and s["label"] == dvp.CONTROL_FAILED


def test_race_round_refused_delete_is_not_a_violation(order):
    f = Fake()
    r = dvp.race_round(f, f, f, "b", 1.0)  # put first: the delete fails its condition
    assert (r["put"], r["delete"], r["after"], r["violation"]) == ("ok", "lose", "v2", False)
