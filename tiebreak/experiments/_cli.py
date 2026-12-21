"""Small command-line helpers shared by `python3 -m tiebreak` and available to new runners.

Exit-code convention (new code should follow it):
    0  clean: everything ran and no violation was found
    1  violation found: a store broke a guarantee (or a claim the caller relies on did not hold)
    2  inconclusive or harness error: something could not be measured, or the command line was wrong
    3  a store could not start (missing binary, busy port, failed start-up), or an unexpected error ended the run

This module imports nothing from tiebreak.core, so it is safe to import before environment variables such as
TIEBREAK_RESULTS_DIR have been set.
"""

from __future__ import annotations

import os
import sys

CLEAN, VIOLATION, INCONCLUSIVE, STORE_FAILED = 0, 1, 2, 3


def use_color(stream=None, no_color: bool = False) -> bool:
    """True if ANSI colours should be used: the stream is a terminal, NO_COLOR is not set and TERM is not 'dumb'."""
    stream = sys.stdout if stream is None else stream
    if no_color or "NO_COLOR" in os.environ or os.environ.get("TERM") == "dumb":
        return False
    try:
        return stream.isatty()
    except (AttributeError, ValueError):
        return False


def _paint(text: str, code: str, stream=None) -> str:
    return f"\033[{code}m{text}\033[0m" if use_color(stream) else text


def red(text: str, stream=None) -> str:
    return _paint(text, "31", stream)


def green(text: str, stream=None) -> str:
    return _paint(text, "32", stream)


def bold(text: str, stream=None) -> str:
    return _paint(text, "1", stream)


def exit_code(clean: bool = True, violation: bool = False, inconclusive: bool = False,
              store_failed: bool = False) -> int:
    """Combine what happened into one exit code. The most serious problem wins: 3, then 2, then 1, then 0.

    A run that could not measure everything (2) or could not start a store (3) never reports 0, even if the
    parts that did run were clean, because "no violation" would then be claimed for something not tested."""
    if store_failed:
        return STORE_FAILED
    if inconclusive:
        return INCONCLUSIVE
    if violation or not clean:
        return VIOLATION
    return CLEAN
