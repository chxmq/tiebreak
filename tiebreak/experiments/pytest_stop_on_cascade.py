"""pytest plugin for the s3-tests cascade re-run (loaded with `-p pytest_stop_on_cascade`; the suite is not modified).

s3-tests deletes every bucket with the session's prefix before each test. Once a test leaves a bucket the store cannot
delete, every later setup fails with BucketNotEmpty. This plugin ends the session at the first such setup failure, so
the runner can resume from that test in a new session with a fresh bucket prefix.
"""

_session = None


def pytest_sessionstart(session):
    global _session
    _session = session


def pytest_runtest_logreport(report):
    if report.when == "setup" and report.failed and "BucketNotEmpty" in str(report.longrepr) and _session:
        _session.shouldstop = "s3-tests cleanup cascade: bucket left by an earlier test cannot be deleted"
