"""Differential analysis of the existing-suite runs: which suite tests fail on a buggy build but pass on its reference.

    python -m tiebreak.experiments.suite_diff

A suite test counts for an issue only if (1) its name concerns the issue's operation, (2) it ran and failed on the
buggy build (a test whose setup failed never ran and does not count), (3) it passes on the fixed sibling build, or on
at least one other store without the issue, and (4) its failure message was not judged unrelated in manual review
(EXCLUDE, with the reason). "cannot run" means none of the relevant tests got past setup on the buggy build.
Each suite was run once per build, so a verdict on a timing-dependent issue (K7) is a single observation.

Input files are chosen by the time stamp in their name (the run's start time), never by the file's modification
time, which changes when a tree is copied, cloned or unpacked. The summary lists every input file with its SHA-256.
"""

from __future__ import annotations

import glob
import hashlib
import json
import os
import re

from ..core.paths import RESULTS

COND = r"if_?match|if_?none_?match|ifmatch|ifnonmatch|ifnonematch|conditional"
DEL = rf"(delete.*({COND}))|(({COND}).*delete)"
COPY = rf"(copy.*({COND}))|(({COND}).*copy)"
RACE = r"concurrent|race|racey|parallel|atomic"
RACE_DEL = r"((concurrent|race|parallel).*(delete|remove))|((delete|remove).*(concurrent|race|parallel))"
OTHERS = ["minio", "seaweedfs", "rustfs", "versity"]  # reference stores when an issue has no fixed sibling build

# Issue id (as reported) -> buggy build, reference builds, relevance filter on the test name, class.
# Earlier lab notes numbered four of them differently: K4 = notes K5, K5 = K6, K6 = K7, K7 = K8.
# class: "concurrency" (needs overlapping requests), "single-request" (visible with one client),
#        "ignored" (the store accepts a conditional header it does not implement).
ISSUES = {
    "K1": dict(store="seaweedfs-4.51", refs=["seaweedfs"], cls="concurrency", ref="SeaweedFS #12208",
               pattern=rf"(multipart.*({COND}))|(({COND}).*multipart)|{RACE}",
               desc="concurrent conditional CompleteMultipartUpload has several winners"),
    "N1": dict(store="seaweedfs", refs=["seaweedfs-fix-versioned-conditional-delete"], cls="concurrency",
               ref="SeaweedFS #12619", pattern=rf"{DEL}|{RACE}",
               desc="concurrent conditional deletes on versioned buckets succeed more than once"),
    "K7": dict(store="versity", refs=["minio", "seaweedfs", "rustfs"], cls="concurrency", ref="Versity #2200",
               pattern=rf"{RACE_DEL}|concurrent_versioning", desc="acknowledged upload lost when it races a delete"),
    "C1": dict(store="ceph", refs=OTHERS, cls="concurrency", ref="Ceph #80925", pattern=rf"{COND}|{RACE}",
               desc="conditional writes in a versioned bucket have several winners"),
    "C2": dict(store="ceph", refs=OTHERS, cls="concurrency", ref="Ceph #80906", pattern=rf"{COND}|{RACE}",
               desc="a conditional request that loses a race is answered success or 500"),
    "K2/K3": dict(store="minio-pools", refs=["minio"], cls="single-request", ref="SILO #199, PR #190", pattern=COND,
                  desc="conditional PutObject and CompleteMultipartUpload checked in the wrong pool"),
    # references: the fixed release and two other stores without the defect. Ceph is not a reference here: s3-tests is
    # Ceph's own suite and Ceph passes tests that encode its own answers.
    "K6": dict(store="rustfs-1.0.4", refs=["rustfs", "minio", "seaweedfs"], cls="single-request",
               ref="RustFS #9081", pattern=COND, desc="If-Match succeeds when the current version is a delete marker"),
    "C3": dict(store="ceph", refs=OTHERS, cls="single-request", ref="Ceph #80922", pattern=DEL,
               desc="conditional delete of a missing object is answered 204"),
    "K4": dict(store="garage", refs=["minio", "seaweedfs", "rustfs"], cls="ignored", ref="Garage #1052",
               pattern=rf"^(?!test_(get|head)_)(?!.*delete).*({COND})", desc="all conditional write headers ignored"),
    "K5": dict(store="minio", refs=["seaweedfs", "rustfs", "versity"], cls="ignored", ref="SILO #10", pattern=DEL,
               desc="conditional deletes ignored"),
    "C4": dict(store="ceph", refs=OTHERS, cls="ignored", ref="Ceph #79570", pattern=COPY,
               desc="CopyObject destination conditions ignored"),
}
# Tests that pass the name filter and the differential rule but fail for another reason (manual review of the
# failure message and the test source). Keyed by issue; "*" applies to every issue of that store.
_SRC_304 = "fails with 304 instead of 412 on a copy-SOURCE precondition, a different Ceph issue (#82230)"
_SAME_UPLOAD = "completes one upload twice and expects the second to fail; unconditional; passes only on MinIO"
_PART_COPY = "UploadPartCopy source precondition; not a conditional write or delete"
EXCLUDE = {
    "K1": {"test_concurrent_metadata_updates": "MSST 3009: 50 unconditional CopyObject metadata updates; 3 of 50 "
                                               "requests failed on 4.51. Nothing conditional or multipart"},
    "K2/K3": {"test_concurrent_metadata_updates": "MSST 3009: unconditional CopyObject metadata updates under load"},
    "N1": {"test_concurrent_metadata_updates": "MSST 3009: unconditional CopyObject metadata updates under load; "
                                               "49 of 50 succeeded on 4.53. Nothing conditional or deleting"},
    "K4": {"test_thundering_herd_versioned": "fails because Garage does not implement PutBucketVersioning",
           "test_metadata_versioning_interaction": "fails because Garage does not implement PutBucketVersioning",
           "test_concurrent_tagging_updates": "fails because Garage does not implement GetObjectTagging",
           "test_upload_part_copy_conditional_copy_if_match": "UploadPartCopy rejected (source too small)",
           "test_upload_part_copy_conditional_copy_if_none_match": "UploadPartCopy rejected (source too small)",
           "test_upload_part_copy_conditional_copy_if_modified_since": "UploadPartCopy rejected (source too small)",
           "test_upload_part_copy_conditional_copy_if_unmodified_since": "UploadPartCopy rejected (source too small)"},
    "K6": {"test_delete_objects_if_match": "fails with KeyError 'Errors': 1.0.4 ignores per-key ETags in DeleteObjects, "
                                           "a different change between 1.0.4 and 1.0.5, not delete-marker handling",
           "test_delete_objects_version_if_match": "fails with KeyError 'Errors' for the same reason",
           "test_upload_part_copy_conditional_copy_if_modified_since": _PART_COPY,
           "test_upload_part_copy_conditional_copy_if_unmodified_since": _PART_COPY},
    "K7": {"test_versioning_concurrent_multi_object_delete": "fails at CreateBucket (BucketAlreadyOwnedByYou), before "
                                                             "any race; MinIO fails the same way"},
    "ceph": {"test_copy_object_ifnonematch_good": _SRC_304, "test_copy_object_if_none_match_fails": _SRC_304,
             "test_complete_multipart_upload_concurrent_complete_attempts": _SAME_UPLOAD,
             "test_complete_multipart_upload_racey_success": _SAME_UPLOAD,
             "test_upload_part_copy_conditional_copy_if_match": _PART_COPY,
             "test_upload_part_copy_conditional_copy_if_none_match": _PART_COPY,
             "test_upload_part_copy_conditional_copy_if_modified_since": _PART_COPY,
             "test_upload_part_copy_conditional_copy_if_unmodified_since": _PART_COPY,
             "test_metadata_versioning_interaction": "fails because Ceph's CopyObject returns no VersionId (a "
                                                     "conformance divergence, not one of C1-C4)"},
}
FAIL = ("failed", "error")  # setup_error means the test never ran and is not counted

# MSST's numbered scripts have names that say little (test_12, test_leader_election_pattern). For the ones that send
# conditional requests, the operations they use are listed here (from reading tests/production/3014.py) in the same
# words the name filters look for, and the filter is applied to "name + description". The other 31 numbered tests
# send no conditional request; for them the name alone is filtered.
NUMBERED_OPS = {
    "test_atomic_counter_with_cas": "put if_match concurrent",        # 20 threads, PutObject If-Match
    "test_leader_election_pattern": "put if_match concurrent",        # threads, PutObject If-Match
    "test_conditional_delete_pattern": "delete if_match",             # one client, DeleteObject If-Match
    "test_distributed_lock_with_etag": "copy source precondition concurrent",  # CopySourceIfMatch: a source condition
}


def s3tests_markers() -> dict[str, set[str]]:
    """pytest marks of every s3-tests test (e.g. fails_on_aws: the expectation contradicts real AWS S3)."""
    from ..core.paths import BUILD
    path = os.path.join(BUILD, "third_party", "ceph-s3-tests", "s3tests", "functional", "test_s3.py")
    marks, pending = {}, set()
    for line in open(path):
        m = re.match(r"@pytest\.mark\.(\w+)", line.strip())
        if m:
            pending.add(m.group(1))
        elif line.startswith("def test_"):
            marks[line[4:line.index("(")]] = pending
            pending = set()
        elif line.strip() and not line.startswith((" ", "#", "@", ")", "]")):
            pending = set()  # ordinary code between tests; a ")" or "]" in column 0 only closes a multi-line mark
    return marks


def _stamp(path: str) -> int:
    return int(re.search(r"-(\d+)\.json$", path).group(1))


USED: dict[str, str] = {}  # input file (relative to results/) -> sha256, recorded in the summary


def latest(store: str, suite: str) -> dict | None:
    """The newest complete run of `suite` on `store`, by the time stamp in the file name."""
    chosen = None
    for f in sorted(glob.glob(os.path.join(RESULTS, "existing_suites", f"{store}-{suite}-*.json")), key=_stamp):
        try:
            d = json.load(open(f))
        except ValueError:
            continue
        if d.get("store") == store and "outcomes" in d:
            chosen = (f, d)
    if chosen is None:
        return None
    with open(chosen[0], "rb") as fh:
        USED[os.path.relpath(chosen[0], RESULTS)] = hashlib.sha256(fh.read()).hexdigest()
    return chosen[1]


def main() -> int:
    report = {}
    marks = s3tests_markers()
    for issue, cfg in ISSUES.items():
        buggy, refs, pattern = cfg["store"], cfg["refs"], cfg["pattern"]
        report[issue] = {"description": cfg["desc"], "reference": cfg["ref"], "class": cfg["cls"], "buggy": buggy,
                         "reference_builds": refs}
        for suite in ("s3tests", "msst", "msst_numbered"):
            b = latest(buggy, suite)
            rs = [r for r in (latest(x, suite) for x in refs) if r]
            if not b or not rs:
                report[issue][suite] = "not run"
                continue
            def subject(t: str) -> str:  # what the name filter sees
                name = t.split("::")[-1]
                return f"{name} {NUMBERED_OPS.get(name, '')}" if suite == "msst_numbered" else name

            relevant = [t for t in b["outcomes"] if re.search(pattern, subject(t), re.I)]
            ran = [t for t in relevant if b["outcomes"][t] != "setup_error"]
            fails = {t for t in ran if b["outcomes"][t] in FAIL}
            passes = set().union(*({t for t, o in r["outcomes"].items() if o == "passed"} for r in rs))
            excl = {**EXCLUDE.get(buggy, {}), **EXCLUDE.get(issue, {})}
            diff = sorted(t for t in fails & passes if t.split("::")[-1] not in excl)
            dropped = sorted(t.split("::")[-1] for t in fails & passes if t.split("::")[-1] in excl)
            verdict = ("DETECTED" if diff else "no test" if not relevant else "cannot run" if not ran else "missed")
            # the fails_on_aws marks belong to s3-tests; MSST tests with the same name are not affected by them
            aws_contradicted = [t.split("::")[-1] for t in diff if suite == "s3tests"
                                and "fails_on_aws" in marks.get(t.split("::")[-1].split("[")[0], set())]
            without_aws = "DETECTED" if set(t.split("::")[-1] for t in diff) - set(aws_contradicted) else (
                verdict if verdict != "DETECTED" else "missed")
            report[issue][suite] = {"verdict": verdict, "verdict_if_fails_on_aws_tests_are_skipped": without_aws,
                                    "differential_tests_marked_fails_on_aws": aws_contradicted,
                                    "relevant_tests": len(relevant), "relevant_tests_run": len(ran),
                                    "differential_tests": diff,
                                    "excluded_after_review": {t: excl[t] for t in dropped}}
            print(f"{issue:6s} {cfg['cls']:14s} {suite:14s} {verdict:10s} relevant {len(ran)}/{len(relevant)} ran, "
                  f"{len(diff)} differential" + (f": {', '.join(t.split('::')[-1] for t in diff[:6])}" if diff else "")
                  + (f" [excluded: {', '.join(dropped)}]" if dropped else "")
                  + (f" [marked fails_on_aws: {', '.join(aws_contradicted)}]" if aws_contradicted else ""), flush=True)
    os.makedirs(os.path.join(RESULTS, "existing_suites"), exist_ok=True)
    report["_inputs"] = dict(sorted(USED.items()))
    path = os.path.join(RESULTS, "existing_suites", "differential-summary.json")
    with open(path + ".tmp", "w") as f:
        json.dump(report, f, indent=1)
    os.replace(path + ".tmp", path)
    print(f"saved: {path} (from {len(USED)} input files)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
