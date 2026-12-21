"""The search in linearizability.check against a brute-force oracle, and a check that the comparison has teeth."""

import random

from tiebreak.core.bruteforce import brute_force, random_history
from tiebreak.core.linearizability import Op, check


def test_check_agrees_with_brute_force_under_both_models():
    for lenient in (False, True):
        rng = random.Random(7)
        nonlin = 0
        for _ in range(1500):
            ops = random_history(rng)
            want = brute_force(ops, lenient)
            nonlin += not want
            assert check(ops, lenient=lenient).linearizable == want, [vars(o) for o in ops]
        assert 150 < nonlin < 1350  # the sample holds plenty of both verdicts


def test_the_comparison_detects_a_search_that_ignores_real_time():
    """A deliberately broken checker (all operations treated as concurrent) must disagree with the oracle."""
    rng = random.Random(11)
    disagreements = 0
    for _ in range(1500):
        ops = random_history(rng)
        blurred = [Op(o.id, o.client, o.kind, 0, float("inf") if o.result == "unknown" else 1, o.result,
                      expect_etag=o.expect_etag, read=o.read, etag=o.etag) for o in ops]
        disagreements += check(blurred, lenient=False).linearizable != brute_force(ops, False)
    assert disagreements > 20


def test_strict_and_lenient_differ_only_on_412_for_a_missing_key():
    h = [Op(0, 0, "put_im", 0, 1, "412", expect_etag='"x"')]  # If-Match on a key that does not exist
    assert not check(h, lenient=False).linearizable
    assert check(h, lenient=True).linearizable
