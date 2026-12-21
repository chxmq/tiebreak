import math

from tiebreak.core.histories import run_histories
from tiebreak.core.linearizability import Op, check
from tiebreak.core.race import Endpoint, ensure_bucket
from tiebreak.core.toy_s3 import ToyS3


def W(i, kind, call, ret, result, client=0, expect=None):
    return Op(i, client, kind, call, ret, result, expect_etag=expect, etag=f"e{i}")


def R(i, call, ret, read, client=0):
    return Op(i, client, "get", call, ret, "ok", read=read)


# ---------------------------------------------------------------- hand-made histories
def test_two_concurrent_inm_one_wins_is_linearizable():
    assert check([W(0, "put_inm", 0, 10, "ok"), W(1, "put_inm", 1, 9, "412", 1), R(2, 20, 21, 0)]).linearizable


def test_two_inm_winners_is_not_linearizable():
    assert not check([W(0, "put_inm", 0, 10, "ok"), W(1, "put_inm", 1, 9, "ok", 1)]).linearizable


def test_read_must_respect_real_time_order():
    # write 0 finishes before write 1 starts; a later read of 0 after write 1 returned is stale
    h = [W(0, "put", 0, 1, "ok"), W(1, "put", 2, 3, "ok"), R(2, 4, 5, 0)]
    assert not check(h).linearizable
    h = [W(0, "put", 0, 1, "ok"), W(1, "put", 2, 6, "ok"), R(2, 4, 5, 0)]  # overlapping: either order allowed
    assert check(h).linearizable


def test_cas_lost_update_is_not_linearizable():
    # init w0; two clients both If-Match e0 and both succeed
    h = [W(0, "put", 0, 1, "ok"), W(1, "put_im", 2, 5, "ok", 1, "e0"), W(2, "put_im", 2, 5, "ok", 2, "e0")]
    assert not check(h).linearizable
    h[2] = W(2, "put_im", 2, 5, "412", 2, "e0")
    assert check(h).linearizable


def test_unknown_outcome_may_or_may_not_apply():
    # an indeterminate inm write followed by a read that sees it, or does not: both fine
    h1 = [W(0, "put_inm", 0, math.inf, "unknown"), R(1, 5, 6, 0)]
    h2 = [W(0, "put_inm", 0, math.inf, "unknown"), R(1, 5, 6, None)]
    assert check(h1).linearizable and check(h2).linearizable


def test_409_has_no_effect():
    h = [W(0, "put_inm", 0, 3, "409"), R(1, 5, 6, None)]
    assert check(h).linearizable
    h = [W(0, "put_inm", 0, 3, "409"), R(1, 5, 6, 0)]
    assert not check(h).linearizable


def test_read_of_unknown_value_is_flagged():
    assert not check([W(0, "put", 0, 1, "ok"), R(1, 2, 3, -1)]).linearizable


# ---------------------------------------------------------------- toy servers (sensitivity / specificity)
def _run(mode, workload, rounds=25, via="single"):
    with ToyS3(mode, race_window_s=0.01) as toy:
        ep = Endpoint("toy", toy.endpoint)
        ensure_bucket(ep, "b")
        return run_histories(ep, "b", workload, via, rounds, writers=4)


def test_multipart_path_on_both_toys():
    """The write path through CompleteMultipartUpload: clean on the correct server, flagged on the racy one."""
    for wl in ("create", "cas"):
        assert _run("correct", wl, rounds=12, via="multipart")["non_linearizable_rounds"] == 0
        assert _run("racy", wl, rounds=12, via="multipart")["non_linearizable_rounds"] >= 8


def test_conditional_delete_workload_on_both_toys():
    good, bad = _run("correct", "cdelete", rounds=15), _run("racy", "cdelete", rounds=15)
    assert good["non_linearizable_rounds"] == 0 and good["multi_winner_rounds"] == 0, good
    assert bad["non_linearizable_rounds"] >= 10 and bad["multi_winner_rounds"] >= 10, bad


def test_saved_histories_reproduce_the_verdicts():
    from tiebreak.core.histories import ops_from_records

    r = _run("racy", "mixed", rounds=10)
    assert len(r["histories"]) == 10
    for h in r["histories"]:
        ops = ops_from_records(h["ops"])
        assert check(ops, lenient=False).linearizable == h["strict"]
        assert check(ops, lenient=True).linearizable == h["lenient"]
    assert sum(not h["strict"] for h in r["histories"]) == r["non_linearizable_rounds"]


def test_checker_specificity_on_correct_toy():
    for wl in ("create", "cas", "mixed"):
        r = _run("correct", wl)
        assert r["non_linearizable_rounds"] == 0, (wl, r)
        assert r["inconclusive_rounds"] == 0


def test_checker_sensitivity_on_racy_toy():
    for wl in ("create", "cas", "mixed"):
        r = _run("racy", wl)
        assert r["non_linearizable_rounds"] >= 10, (wl, r)


def test_delete_semantics():
    # put, then delete, then read absent: fine; read of the deleted value after delete returned: stale
    assert check([W(0, "put", 0, 1, "ok"), Op(1, 0, "delete", 2, 3, "ok"), R(2, 4, 5, None)]).linearizable
    assert not check([W(0, "put", 0, 1, "ok"), Op(1, 0, "delete", 2, 3, "ok"), R(2, 4, 5, 0)]).linearizable
    # conditional delete with a stale etag must not succeed
    h = [W(0, "put", 0, 1, "ok"), W(1, "put", 2, 3, "ok"), Op(2, 0, "delete_im", 4, 5, "ok", expect_etag="e0")]
    assert not check(h).linearizable
    h[2] = Op(2, 0, "delete_im", 4, 5, "412", expect_etag="e0")
    assert check(h).linearizable


def test_churn_on_toy_correct_is_clean():
    r = _run("correct", "churn-nocd", rounds=15)
    assert r["non_linearizable_rounds"] == 0, r


def test_churn_sensitivity_and_specificity():
    for wl in ("churn", "churn-nocd"):
        good = _run("correct", wl, rounds=20)
        bad = _run("racy", wl, rounds=20)
        assert good["non_linearizable_rounds"] == 0 and good["unknown_outcome_ops"] == 0, (wl, good)
        assert bad["non_linearizable_rounds"] >= 8, (wl, bad)


def test_error_mapping_and_noeffect():
    from botocore.exceptions import ClientError

    from tiebreak.core.histories import _result

    def err(status, code):
        return ClientError({"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}}, "Op")

    assert _result(err(404, "NoSuchKey")) == "404"
    assert _result(err(404, "NoSuchUpload")) == "noeffect"  # a vanished upload is not "key missing"
    assert _result(err(404, "NoSuchBucket")) == "noeffect"
    assert _result(err(400, "InvalidRequest")) == "noeffect"
    assert _result(err(503, "SlowDown")) == "unknown"
    assert _result(err(412, "PreconditionFailed")) == "412"
    # a rejected write has no effect: reading the previous value afterwards is fine, reading its payload is not
    assert check([W(0, "put", 0, 1, "ok"), W(1, "put_inm", 2, 3, "noeffect"), R(2, 4, 5, 0)]).linearizable
    assert not check([W(0, "put", 0, 1, "ok"), W(1, "put_inm", 2, 3, "noeffect"), R(2, 4, 5, 1)]).linearizable


def test_missing_etags_never_match():
    h = [Op(0, 0, "put", 0, 1, "ok", etag=None), Op(1, 0, "put_im", 2, 3, "ok", expect_etag=None, etag="e1")]
    assert not check(h).linearizable
