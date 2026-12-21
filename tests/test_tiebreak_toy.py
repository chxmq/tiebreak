"""Harness validity: it must catch a known-racy server (sensitivity) and stay silent on a correct one (specificity)."""

import pytest

from tiebreak.core.race import (
    Endpoint,
    cas_race,
    create_race,
    ensure_bucket,
    single_client_probe,
    summarize_cas,
    summarize_create,
)
from tiebreak.core.toy_s3 import ToyS3

BUCKET = "ism-validation-toy"


@pytest.fixture
def correct():
    with ToyS3("correct") as s:
        ep = Endpoint("toy-correct", s.endpoint)
        ensure_bucket(ep, BUCKET)
        yield ep


@pytest.fixture
def racy():
    with ToyS3("racy", race_window_s=0.02) as s:
        ep = Endpoint("toy-racy", s.endpoint)
        ensure_bucket(ep, BUCKET)
        yield ep


def test_probe_passes_on_correct_server(correct):
    assert single_client_probe(correct, BUCKET).passes


def test_probe_passes_even_on_racy_server(racy):
    # the point of the whole study: the usual single-client smoke test cannot see the check-then-write race
    assert single_client_probe(racy, BUCKET).passes


def test_create_race_is_silent_on_correct_server(correct):
    s = summarize_create(create_race(correct, BUCKET, rounds=40, writers=8))
    assert s["multiple_winner_rounds"] == 0 and s["winner_not_persisted_rounds"] == 0
    assert s["zero_winner_rounds"] == 0 and s["error_rounds"] == 0


def test_create_race_catches_racy_server(racy):
    s = summarize_create(create_race(racy, BUCKET, rounds=40, writers=8))
    assert s["multiple_winner_rounds"] >= 30  # almost every round, with a 20 ms window and 8 writers
    assert s["max_winners_in_a_round"] >= 2


def test_cas_is_silent_on_correct_server(correct):
    s = summarize_cas(cas_race(correct, BUCKET, rounds=40, writers=8))
    assert s["total_lost_updates"] == 0 and s["error_rounds"] == 0


def test_cas_catches_lost_updates_on_racy_server(racy):
    s = summarize_cas(cas_race(racy, BUCKET, rounds=40, writers=8))
    assert s["rounds_with_lost_update"] >= 20
