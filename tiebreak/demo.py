"""Tiebreak classroom demo.

    python3 -m tiebreak demo --offline          # toy servers only: no store needed (about 5 s)
    python3 -m tiebreak demo --offline --check  # verify the toy claims, exit non-zero if one fails
    python3 -m tiebreak demo --check            # before class: verify every claim below with a few rounds
    python3 -m tiebreak demo --pause            # the full demo, waiting for Enter between steps
    python3 -m tiebreak demo --step 3           # one step
(`python3 -m tiebreak.demo ...` works the same way.)

Offline steps (two toy S3 servers inside this program, on a port the OS picks; each step takes 1-2 s):
  1  The usual check passes             one client writes twice, expects 412: both toys pass
  2  A concurrent race tells them apart  4 clients create the same key at once: only the racy toy lets 2+ win
  3  The checker explains the failure    record histories of conditional deletes, check linearizability

Full demo steps (each real store is started on 127.0.0.1 with throwaway data and stopped afterwards).
Each step takes a few seconds plus the store's start-up time; step 6 runs the most rounds and is the longest.
  1  Can we trust the tester?           racy and correct toy servers (no store needed)
  2  The usual check passes             single-client checks on SeaweedFS
  3  Tiebreak finds the bug          two clients send the same conditional delete on SeaweedFS
  4  The maintainer's fix               the same race on a build that contains PR #12624
  5  A lock that one header switches off  MinIO: a legal-hold header skips the bucket's default lock
  6  A confirmed upload vanishes        Versity Gateway: an upload racing a delete loses its version

Steps 2 and 3 need a SeaweedFS build WITHOUT PR #12624, i.e. 4.53 or earlier. The fix was first released in 4.54, so
a current Homebrew `weed` already contains it; build a pinned 4.53 with scripts/build_prefix_stores.sh (see the
script's usage text). The demo prefers a registered `seaweedfs-4.53` build and otherwise uses `weed` from PATH; it
prints the version the store reports and says so when that build already contains the fix.

Exit codes: 0 every step ran and every claim held; 1 a claim did not hold; 2 a step could not run (2 wins if both
happen); 130 interrupted.
"""

from __future__ import annotations

import argparse
import datetime as dt
import re
import sys
import threading
import time
import uuid
from contextlib import contextmanager

from .experiments._cli import use_color

BUCKET = "demo"
SEAWEEDFS_CANDIDATES = ("seaweedfs-4.53", "seaweedfs")  # a pinned pre-fix build first, then `weed` on PATH
FIX_CANDIDATES = ("seaweedfs-fix-latest", "seaweedfs-fix-versioned-conditional-delete")
FIX_RELEASE = (4, 54)  # first SeaweedFS release that contains PR #12624 (fix for #12619)

HELD, CLAIM_FAILED, COULD_NOT_RUN = "held", "claim did not hold", "could not run"

_COLOR = False
_QUIET = False  # --check: measured lines only, no narration


class StepUnavailable(Exception):
    """A step cannot run here (missing store, nothing measurable). The message is shown to the audience."""


# ------------------------------------------------------------------ output
def _c(text: str, code: str) -> str:
    return f"\033[{code}m{text}\033[0m" if _COLOR else text


def title(n: int, text: str) -> None:
    print()
    print(_c(f"== Step {n}: {text} " + "=" * max(0, 60 - len(text)), "1;36"))


def say(text: str) -> None:
    """Narration (suppressed by --check)."""
    if not _QUIET:
        print("   " + text)


def info(text: str) -> None:
    print("   " + text)


def kept(text: str) -> None:
    """A measured line where the server kept the guarantee."""
    print("   " + _c("kept  ", "1;32") + text)


def broke(text: str) -> None:
    """A measured line where the server broke the guarantee."""
    print("   " + _c("BROKE ", "1;31") + text)


def note(text: str) -> None:
    print("   " + _c("note  ", "1;33") + text)


def failed(text: str) -> None:
    print("   " + _c(text, "1;31"))


def recorded(text: str) -> None:
    print("   " + _c("recorded result ", "1") + text)


def pause(args) -> None:
    if args.pause and sys.stdin.isatty() and sys.stdout.isatty():
        input("   [Enter] to continue")


# ------------------------------------------------------------------ helpers
@contextmanager
def _toy(mode: str):
    """A toy S3 server inside this process on an ephemeral port, with the demo bucket created."""
    from .core.race import Endpoint, ensure_bucket
    from .core.toy_s3 import ToyS3

    with ToyS3(mode, race_window_s=0.01, port=0) as toy:
        ep = Endpoint(f"toy-{mode}", toy.endpoint)
        ensure_bucket(ep, BUCKET)
        yield ep


@contextmanager
def _store(name: str | None, what: str):
    """Start a registered store, print the version it reports, stop it afterwards."""
    from .core.stores import STARTERS, running

    if not name or name not in STARTERS:
        raise StepUnavailable(f"{what} is not registered (looked for: {name or 'none'}); "
                              "see `python3 -m tiebreak stores`")
    with running(STARTERS[name]) as st:
        info(f"store: {name}, version reported by the store: {st.version}")
        yield st


def _first_registered(candidates) -> str | None:
    try:
        from .core.stores import STARTERS
    except Exception:  # noqa: BLE001
        return None
    return next((n for n in candidates if n in STARTERS), None)


def _contains_fix(st) -> bool | None:
    """Whether a SeaweedFS build contains PR #12624: True, False, or None when the version cannot be read.
    Prints one note when the build already contains the fix or its version is unknown."""
    ver = str(getattr(st, "version", ""))
    m = re.search(r"(\d+)\.(\d+)", ver)
    if "fix" in ver.lower() or (m and (int(m[1]), int(m[2])) >= FIX_RELEASE):
        note(f"This build ({ver}) already contains the fix (PR #12624, first released in 4.54), so this step "
             "is expected to show zero violations.")
        return True
    if not m:
        note(f"Could not read a release number from '{ver}'. This step needs a build without PR #12624 "
             "(4.53 or earlier).")
        return None
    return False


def _rounds_with_double_delete(r: dict) -> int:
    v = r.get("rounds_with_multiple_successful_deletes")
    if v is None:  # fall back to the histogram if the summary key was renamed
        hist = r.get("successes_per_round_histogram") or {}
        v = sum(c for k, c in hist.items() if int(k) >= 2)
    return int(v)


def _broken_rounds(r: dict) -> int:
    """Rounds whose answers no one-at-a-time order explains, under the lenient model: a store that only sends the
    other refusal code (404 instead of 412 or the reverse) is not counted, because that breaks no guarantee."""
    v = r.get("non_linearizable_rounds_lenient")
    return int(v if v is not None else r.get("non_linearizable_rounds", 0))


def _marker_counts(r: dict) -> dict:
    for k, v in r.items():
        if str(k).startswith("delete_markers") and isinstance(v, dict) and v:
            return v
    return {}


def _reason(exc: BaseException) -> str:
    """One short line for 'step N could not run: ...'."""
    if isinstance(exc, StepUnavailable):
        return str(exc)
    if isinstance(exc, FileNotFoundError):
        return f"program not found: {exc.filename or exc} (is the store installed?)"
    msg = (str(exc).strip().splitlines() or [""])[0]
    if "already in use" in msg:
        return f"{msg} (stop that program, or wait until it has finished)"
    try:
        from botocore.exceptions import BotoCoreError, ClientError
        if isinstance(exc, ClientError):
            err = exc.response.get("Error", {})
            return f"a request failed: {err.get('Code', '?')} {err.get('Message', '')}".strip()
        if isinstance(exc, BotoCoreError):
            return f"a request failed: {msg}"
    except ImportError:
        pass
    text = f"{type(exc).__name__}: {msg}" if msg else type(exc).__name__
    return text if len(text) <= 200 else text[:197] + "..."


# ------------------------------------------------------------------ offline steps (toy servers only)
def off_step1(args) -> bool:
    from .core.race import single_client_probe

    title(1, "The usual check passes")
    say("Two tiny S3 servers run inside this program. One is correct. The other checks the condition, waits")
    say("10 ms, then writes, so two clients can both pass the check (a check-then-write race).")
    say("The usual test: one client writes a key twice with 'create only if absent' and expects 412 the second time.")
    passes = {}
    for mode in ("correct", "racy"):
        with _toy(mode) as ep:
            passes[mode] = single_client_probe(ep, BUCKET).passes
        (kept if passes[mode] else broke)(f"{mode:7s} toy server: single-client checks "
                                          f"{'PASS' if passes[mode] else 'FAIL'}")
    if all(passes.values()):
        say("Both servers pass. With one request at a time, the race cannot show.")
    else:
        say("A server failed even the single-client check, which the demo does not expect.")
    return all(passes.values())


def off_step2(args) -> bool:
    from .core.race import create_race, summarize_create

    title(2, "A concurrent race tells them apart")
    say("Now 4 clients send 'create only if absent' for the same new key at the same moment. Exactly one may win.")
    n, multi = args.rounds, {}
    for mode in ("correct", "racy"):
        with _toy(mode) as ep:
            res = create_race(ep, BUCKET, rounds=n, writers=4)
        s = summarize_create(res)
        multi[mode] = s.get("multiple_winner_rounds", sum(1 for r in res if r.n_wins >= 2))
        (broke if multi[mode] else kept)(f"{mode:7s} toy server: rounds with more than one winner: {multi[mode]}/{n}")
    held = multi["racy"] > 0 and multi["correct"] == 0
    if held:
        say(f"The racy server let several clients win in {multi['racy']}/{n} rounds. The correct one never did.")
    else:
        say(f"Unexpected: racy {multi['racy']}/{n}, correct {multi['correct']}/{n}.")
    return held


_KIND = {"put": "write", "put_inm": "write if absent", "put_im": "write if unchanged", "get": "read",
         "delete": "delete", "delete_im": "delete if unchanged"}


def off_step3(args) -> bool:
    from .core.histories import ops_from_records, run_histories
    from .core.linearizability import check

    title(3, "The checker explains the failure")
    say("Counting winners only works for simple races. Tiebreak records every request with its start and end")
    say("time, and asks whether any one-at-a-time order of the requests explains every answer (linearizability).")
    say("Workload: client 0 writes a key, then 4 clients send 'delete if unchanged' for it at once, then read it.")
    say("A round counts only if no order explains the answers. Which refusal code (404 or 412) a server sends")
    say("is checked elsewhere and does not count here.")
    n, flagged, racy = args.rounds, {}, None
    for mode in ("correct", "racy"):
        with _toy(mode) as ep:
            r = run_histories(ep=ep, bucket=BUCKET, workload="cdelete", via="single", rounds=n, writers=4)
        flagged[mode] = _broken_rounds(r)
        (broke if flagged[mode] else kept)(f"{mode:7s} toy server: rounds with no valid order: {flagged[mode]}/{n}")
        if mode == "racy":
            racy = r
    held = flagged["racy"] > 0 and flagged["correct"] == 0
    bad = next((h for h in (racy or {}).get("histories", []) if h.get("lenient", h.get("strict")) is False), None)
    if bad is not None:
        ops = bad["ops"]
        # Recorded times are relative integers whose unit has changed between harness versions (microseconds, then
        # nanoseconds). A racy-toy round lasts well over 20 ms and under a second, so its span tells the unit.
        span = max([d["call"] for d in ops] + [d["ret"] for d in ops if d.get("ret") is not None])
        per_ms = 1e6 if span > 1e6 else 1e3

        def ms(t):
            return "?" if t is None else f"{t / per_ms:.1f}"

        say("One recorded round on the racy server (times in ms from the first request):")
        for d in ops:
            say(f"  client {d['c']}  {_KIND.get(d['kind'], d['kind']):20s} {ms(d['call']):>6} .. {ms(d.get('ret')):>6}"
                f"  -> {d['result']}")
        verdict = check(ops_from_records(ops), lenient=True)
        wins = sum(1 for d in ops if d["kind"] == "delete_im" and d["result"] == "ok")
        if wins >= 2:
            say(f"{wins} clients were told 'deleted' for the same version. In any one-at-a-time order only the first")
            say("delete can succeed, so no valid order exists.")
        same = not verdict.linearizable
        (kept if same else broke)("re-checked from the saved history: "
                                  + ("no valid order, same verdict" if same else "a valid order exists, verdict differs"))
        held = held and same
    if held:
        say(f"Racy server: {flagged['racy']}/{n} rounds have no valid order. Correct server: {flagged['correct']}/{n}.")
        say("This is the check Tiebreak runs on real stores. Next: python3 -m tiebreak demo (needs stores).")
    else:
        say(f"Unexpected: racy {flagged['racy']}/{n}, correct {flagged['correct']}/{n}.")
    return held


# ------------------------------------------------------------------ full demo steps
def step1(args) -> bool:
    from .core.histories import run_histories

    title(1, "Can we trust the tester?")
    say("Two tiny S3 servers: one correct, one with a deliberate check-then-write race.")
    say("4 clients race on the same key; the checker decides whether any valid order explains what they saw.")
    n, flagged = args.rounds, {}
    for mode in ("correct", "racy"):
        with _toy(mode) as ep:
            r = run_histories(ep=ep, bucket=BUCKET, workload="create", via="single", rounds=n, writers=4)
        flagged[mode] = _broken_rounds(r)
        (broke if flagged[mode] else kept)(f"{mode:7s} toy server: {flagged[mode]}/{n} rounds broke the guarantee")
    caught, quiet = flagged["racy"] > 0, flagged["correct"] == 0
    say(("The checker caught the planted race" if caught else "The checker MISSED the planted race")
        + f" ({flagged['racy']}/{n} rounds) and "
        + ("raised no false alarm on the correct server." if quiet
           else f"flagged the correct server in {flagged['correct']}/{n} rounds (false alarms)."))
    return caught and quiet


def _sequential_delete_twice(st, bucket: str) -> tuple[str, str]:
    from .core.delete_race import _del
    from .core.race import make_client

    cl = make_client(st.endpoint)
    k = f"demo-{uuid.uuid4().hex[:8]}"
    etag = cl.put_object(Bucket=bucket, Key=k, Body=b"x")["ETag"]
    return _del(cl, bucket, k, etag), _del(cl, bucket, k, etag)


def step2(args) -> bool:
    from .core.race import make_bucket, single_client_probe

    title(2, "The usual check passes")
    say("SeaweedFS. The standard test: one client, one request at a time.")
    say("This step and the next need a build without the fix (PR #12624), i.e. 4.53 or earlier.")
    with _store(args.seaweedfs, "a SeaweedFS build") as st:
        _contains_fix(st)
        b = "demo-versioned"
        make_bucket(st.endpoint, b, "enabled")
        p = single_client_probe(st.endpoint, b)
        (kept if p.passes else broke)(f"write twice, expect 412 (create-only and update-only checks): "
                                      f"{'PASS' if p.passes else 'FAIL'}")
        first, second = _sequential_delete_twice(st, b)
    seq_ok = first == "ok" and second in ("412", "404")
    (kept if seq_ok else broke)(f"delete-if-unchanged, sent twice in a row: first {first.upper()}, second {second}")
    if p.passes and seq_ok:
        say("By the usual standard, this SeaweedFS build is correct.")
    else:
        say("Even the one-request-at-a-time check fails on this build.")
    return p.passes and seq_ok


def _delete_race(st, rounds: int) -> dict:
    from .core.delete_race import concurrent
    from .core.race import make_bucket

    b = "demo-versioned"
    make_bucket(st.endpoint, b, "enabled")
    return concurrent(st.endpoint, b, rounds=rounds, writers=2)


def step3(args) -> bool:
    title(3, "Tiebreak finds the bug")
    say("Same store, same request, but two clients send it at the same moment:")
    say("'delete this object if it is still version X'. At most one of them may be told 'deleted'.")
    say("The race needs the two requests to be sent within about a millisecond of each other (being re-measured).")
    n = args.rounds
    with _store(args.seaweedfs, "a SeaweedFS build") as st:
        fixed = _contains_fix(st)
        r = _delete_race(st, n)
    multi = _rounds_with_double_delete(r)
    args.measured["before"] = (multi, n)
    (broke if multi else kept)(f"rounds where BOTH clients were told 'deleted': {multi}/{n}")
    markers = _marker_counts(r)
    if multi and markers:
        m = max(markers, key=markers.get)
        say(f"SeaweedFS's own version list shows {m} delete markers for such a key: both deletes really ran.")
    if multi:
        say("This is the bug we reported as seaweedfs/seaweedfs#12619. The maintainer fixed it in PR #12624.")
    elif fixed:
        say("No round showed the bug, as expected for a build that contains the fix.")
    else:
        say("No round showed the bug in this run. The race depends on timing; try again with --rounds 50.")
        recorded("(recorded): SeaweedFS 4.53, 2 clients: both told 'deleted' in 248/250 rounds on macOS.")
    return multi > 0


def step4(args) -> bool:
    title(4, "The maintainer's fix")
    say("A SeaweedFS build that contains PR #12624, built from the official repository. Same race, same machine.")
    n = args.rounds
    with _store(args.fix_build, "a SeaweedFS build with the fix (build one with scripts/build_prefix_stores.sh)") as st:
        r = _delete_race(st, n)
    after = _rounds_with_double_delete(r)
    (broke if after else kept)(f"rounds where both clients were told 'deleted': {after}/{n}")
    before = args.measured.get("before")
    if before:
        say(f"Before the fix: {before[0]}/{before[1]} rounds. After the fix: {after}/{n}.")
    else:
        say(f"After the fix: {after}/{n} rounds (run step 3 first to see the before value).")
    if after:
        say("The fix build still let both deletes succeed. Check which build ran (version line above).")
    return after == 0


def step5(args) -> bool:
    from botocore.exceptions import ClientError

    from .core.race import make_client

    title(5, "A lock that one header switches off")
    say("MinIO. Bucket rule: every new backup is locked for 1 day (GOVERNANCE mode).")
    say("We upload one backup normally and one with the header 'legal hold: OFF', then try to delete both.")
    outcome = {}
    with _store("minio", "MinIO") as st:
        cl = make_client(st.endpoint)
        b = f"demo-locked-{uuid.uuid4().hex[:6]}"
        cl.create_bucket(Bucket=b, ObjectLockEnabledForBucket=True)
        cl.put_object_lock_configuration(Bucket=b, ObjectLockConfiguration={
            "ObjectLockEnabled": "Enabled", "Rule": {"DefaultRetention": {"Mode": "GOVERNANCE", "Days": 1}}})
        for label, kw in (("normal upload", {}), ("with legal-hold OFF header", {"ObjectLockLegalHoldStatus": "OFF"})):
            key = f"backup-{uuid.uuid4().hex[:6]}"
            vid = cl.put_object(Bucket=b, Key=key, Body=b"payroll.db", **kw).get("VersionId")
            if not vid:
                raise StepUnavailable("the store returned no version id, so it does not support Object Lock here")
            mode = cl.head_object(Bucket=b, Key=key, VersionId=vid).get("ObjectLockMode") or "NONE"
            try:
                cl.delete_object(Bucket=b, Key=key, VersionId=vid)
                outcome[label] = "DELETED"
            except ClientError:
                outcome[label] = "refused (locked)"
            # a deleted backup is shown as a note, not BROKE: Amazon S3 does the same
            (kept if outcome[label] != "DELETED" else note)(
                f"{label:28s} lock={mode:10s} delete attempt: {outcome[label]}")
    held = outcome.get("normal upload") != "DELETED" and outcome.get("with legal-hold OFF header") == "DELETED"
    if held:
        say("The header 'legal hold: OFF' silently opted the second backup out of the bucket's default lock.")
        recorded("(recorded): Amazon S3 behaves the same way, so this is a trap for backup tools, "
                 "not a MinIO bug.")
    elif outcome.get("normal upload") == "DELETED":
        say("Even the normal upload could be deleted: the bucket's default lock was not applied.")
    else:
        say("Both backups were protected on this build: the header did not switch the lock off.")
    return held


def step6(args) -> bool:
    from botocore.exceptions import ClientError

    from .core.race import make_client

    title(6, "A confirmed upload vanishes")
    say("Versity Gateway, versioning on. Client A uploads a new version while client B deletes the key.")
    say("Versioning promises that every acknowledged version is kept. We ask for each version A was given.")
    n = 40 if args.check else max(100, args.rounds * 5)
    count = {"lost": 0, "present": 0, "wrong_bytes": 0, "upload_failed": 0, "no_version_id": 0, "read_error": 0}
    example = None
    with _store("versity", "Versity Gateway") as st:
        cl, a, b = make_client(st.endpoint), make_client(st.endpoint), make_client(st.endpoint)
        bucket = f"demo-versioned-{uuid.uuid4().hex[:6]}"
        cl.create_bucket(Bucket=bucket)
        cl.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
        for _ in range(n):
            key = uuid.uuid4().hex
            cl.put_object(Bucket=bucket, Key=key, Body=b"v0")
            data, res, bar = uuid.uuid4().hex.encode(), {}, threading.Barrier(2)

            def put():
                bar.wait()
                try:
                    res["vid"] = a.put_object(Bucket=bucket, Key=key, Body=data).get("VersionId")
                except Exception as exc:  # noqa: BLE001
                    res["put_error"] = type(exc).__name__

            def delete():
                bar.wait()
                try:
                    b.delete_object(Bucket=bucket, Key=key)
                except Exception:  # noqa: BLE001
                    pass

            ts = [threading.Thread(target=put), threading.Thread(target=delete)]
            for t in ts:
                t.start()
            for t in ts:
                t.join()
            vid = res.get("vid")
            if "put_error" in res:
                count["upload_failed"] += 1
                continue
            if not vid or vid == "null":
                count["no_version_id"] += 1
                continue
            try:
                body = cl.get_object(Bucket=bucket, Key=key, VersionId=vid)["Body"].read()
                count["present" if body == data else "wrong_bytes"] += 1
            except ClientError as exc:
                status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
                code = exc.response.get("Error", {}).get("Code", "")
                if status == 404 or code in ("NoSuchVersion", "NoSuchKey"):
                    count["lost"] += 1
                    example = example or (vid, code or str(status))
                else:
                    count["read_error"] += 1
            except Exception:  # noqa: BLE001
                count["read_error"] += 1
    checked = count["lost"] + count["present"] + count["wrong_bytes"]
    if checked == 0:
        raise StepUnavailable(f"no upload was acknowledged with a version id in {n} rounds, so nothing was checked")
    lost = count["lost"]
    (broke if lost else kept)(f"uploads told 'saved' whose version is gone afterwards: {lost}/{checked}")
    skipped = {k: v for k, v in count.items() if k in ("upload_failed", "no_version_id", "read_error") and v}
    if skipped:
        note("not counted: " + ", ".join(f"{k.replace('_', ' ')} {v}" for k, v in skipped.items()))
    if count["wrong_bytes"]:
        broke(f"versions that returned different bytes than were uploaded: {count['wrong_bytes']}/{checked}")
    if lost:
        say(f"For example, version {example[0]} now answers {example[1]}: the data is gone.")
        say("This is a known bug, versity/versitygw#2200 (reported in June 2026). We added our results to it.")
        recorded("(recorded): the same race lost 0/100 uploads on SeaweedFS 4.53, MinIO and RustFS 1.0.5.")
    else:
        say("No acknowledged upload was lost in this run. The race depends on timing and platform.")
        recorded("(recorded): Versity 1.11.0 lost 45/250 acknowledged uploads on macOS, "
                 "0/250 in the Linux container.")
    return lost > 0


OFFLINE_STEPS = {1: off_step1, 2: off_step2, 3: off_step3}
STEPS = {1: step1, 2: step2, 3: step3, 4: step4, 5: step5, 6: step6}

# shown when a step cannot run, so the audience still sees what the step would have shown
RECORDED = {
    1: "(recorded): correct toy server 0 of 120 rounds flagged, racy toy server 120 of 120.",
    2: "(recorded): SeaweedFS 4.53 passed the single-client probe in 10/10 runs; a delete sent twice "
       "gave 204, then 412.",
    3: "(recorded): SeaweedFS 4.53, 2 clients: both told 'deleted' in 248/250 rounds on macOS, "
       "175/250 in the Linux container.",
    4: "(recorded): build with the fix, 2 clients: 0/250 rounds on macOS and on Linux.",
    5: "(recorded): on MinIO and on Amazon S3, an upload with a legal-hold header (ON or OFF) gets no "
       "default retention.",
    6: "(recorded): Versity 1.11.0 lost 45/250 acknowledged uploads on macOS, 0/250 in the Linux container.",
}
OFFLINE_RECORDED = {
    3: "(recorded): correct toy server 0 of 120 rounds flagged, racy toy server 120 of 120.",
}


def run_step(n: int, steps: dict, recorded_results: dict, args) -> str:
    try:
        held = steps[n](args)
    except KeyboardInterrupt:
        raise
    except Exception as exc:  # noqa: BLE001  (one failing step must not end the demo)
        failed(f"step {n} could not run: {_reason(exc)}")
        if n in recorded_results:
            recorded(recorded_results[n])
        return COULD_NOT_RUN
    return HELD if held else CLAIM_FAILED


def _summary(results: dict[int, str]) -> int:
    bad = [n for n, r in results.items() if r == CLAIM_FAILED]
    cannot = [n for n, r in results.items() if r == COULD_NOT_RUN]
    code = 2 if cannot else 1 if bad else 0
    ran = len(results) - len(cannot)
    if code == 0:
        text = f"summary: all {len(results)} step(s) ran and every claim held (exit 0)"
    else:
        parts = [f"{ran} of {len(results)} step(s) ran"]
        if bad:
            parts.append("claim did not hold in step " + ", ".join(map(str, bad)))
        if cannot:
            parts.append("could not run: step " + ", ".join(map(str, cannot)))
        text = "summary: " + "; ".join(parts) + f" (exit {code})"
    print()
    print(_c(text, "1;32" if code == 0 else "1;31"))
    return code


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        prog="python3 -m tiebreak demo",
        description="Tiebreak classroom demo. Every server runs on 127.0.0.1 with throwaway data.",
        epilog="Exit codes: 0 all steps ran and every claim held; 1 a claim did not hold; 2 a step could not run.")
    ap.add_argument("--offline", action="store_true",
                    help="use only the two toy servers inside this program (steps 1-3, no store needed, about 5 s); "
                         "the fallback for a classroom and the first thing to try")
    ap.add_argument("--check", action="store_true",
                    help="verify every claim the demo relies on with a few rounds (5 per race, 40 for step 6), "
                         "with little narration; exits non-zero if a claim does not hold or a step cannot run. "
                         "With --offline it checks the toy claims only")
    ap.add_argument("--step", type=int, choices=sorted(STEPS), metavar="N",
                    help="run only step N (1-6, or 1-3 with --offline)")
    ap.add_argument("--rounds", type=int, default=None, metavar="R",
                    help="rounds per race (default 20, or 5 with --check); step 6 runs max(100, 5R) rounds")
    ap.add_argument("--pause", action="store_true", help="wait for Enter between steps (terminal only)")
    ap.add_argument("--no-color", action="store_true",
                    help="no colours (also off when NO_COLOR is set or the output is not a terminal)")
    ap.add_argument("--seaweedfs", default=None, metavar="STORE",
                    help="registered store for steps 2-3; it must be a build without PR #12624 "
                         f"(default: the first registered of {', '.join(SEAWEEDFS_CANDIDATES)})")
    ap.add_argument("--fix-build", default=None, metavar="STORE",
                    help=f"registered store for step 4 (default: the first registered of {', '.join(FIX_CANDIDATES)})")
    return ap


def main(argv: list[str] | None = None) -> int:
    global _COLOR, _QUIET
    ap = build_parser()
    args = ap.parse_args(argv)
    steps, recorded_results = (OFFLINE_STEPS, OFFLINE_RECORDED) if args.offline else (STEPS, RECORDED)
    if args.step is not None and args.step not in steps:
        ap.error(f"--step {args.step}: offline mode has steps {min(steps)}-{max(steps)}")
    if args.rounds is not None and args.rounds < 1:
        ap.error("--rounds must be at least 1")
    _COLOR = use_color(sys.stdout, no_color=args.no_color)
    _QUIET = args.check
    args.rounds = args.rounds or (5 if args.check else 20)
    args.measured = {}
    if not args.offline:
        args.seaweedfs = args.seaweedfs or _first_registered(SEAWEEDFS_CANDIDATES)
        args.fix_build = args.fix_build or _first_registered(FIX_CANDIDATES)

    mode = "offline: two toy servers inside this program, no store needed" if args.offline \
        else "all stores local (127.0.0.1), throwaway data"
    print(_c("Tiebreak: can you trust a self-hosted S3 store's conditional writes and locks?", "1"))
    print(f"   {dt.datetime.now():%Y-%m-%d %H:%M}  |  {mode}" + ("  |  checking claims" if args.check else ""))
    order = [args.step] if args.step else sorted(steps)
    results: dict[int, str] = {}
    t0 = time.time()
    try:
        for n in order:
            results[n] = run_step(n, steps, recorded_results, args)
            if n != order[-1]:
                pause(args)
    except KeyboardInterrupt:
        print()
        failed("interrupted; any store started by the demo has been stopped")
        return 130
    code = _summary(results)
    if args.check:
        print(f"   ({time.time() - t0:.0f} s)")
    return code


if __name__ == "__main__":
    raise SystemExit(main())
