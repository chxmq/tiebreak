"""Cluster bootstrap over fresh-store trials, reported next to the t/Wilson intervals.

Rounds on one store instance are not independent, so the trial is the unit that is resampled: draw as many trials as
there are, with replacement, pool their events and rounds, and take percentiles of the pooled rate. With few trials
the interval is narrow (five trials give only 126 distinct resamples), and if every trial has the same rate it is that
rate. Used by report_numbers.py.
"""

from __future__ import annotations

import random

RESAMPLES, SEED, LEVEL = 10_000, 1, 0.95


def interval(events: list[int], rounds: list[int], resamples: int = RESAMPLES, seed: int = SEED) -> tuple[float, float]:
    """Percentile interval (LEVEL) of the pooled rate over trials resampled with replacement; trial i had
    events[i] events among rounds[i] evaluated rounds."""
    assert len(events) == len(rounds) and all(r > 0 for r in rounds)
    k, rng = len(events), random.Random(seed)
    rates = []
    for _ in range(resamples):
        picks = [rng.randrange(k) for _ in range(k)]
        rates.append(sum(events[i] for i in picks) / sum(rounds[i] for i in picks))
    rates.sort()
    tail = (1 - LEVEL) / 2
    return rates[round(tail * (resamples - 1))], rates[round((1 - tail) * (resamples - 1))]
