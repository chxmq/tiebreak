"""How long does the Python client take to build and sign one request? ("about 0.3 ms")

The HTTP send is replaced by a stub that answers at once, so the measured time is what boto3 spends before and
after the wire: serialising, signing and parsing. 20,000 PutObject calls with If-None-Match, one thread.
"""
import os
import statistics
import sys
import time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import botocore.awsrequest
import botocore.httpsession
from tiebreak.core.race import Endpoint, make_client

SENT = [0.0]

def fake_send(self, request):
    SENT[0] = time.perf_counter()
    return botocore.awsrequest.AWSResponse(request.url, 200, {"ETag": '"0"'}, type("Raw", (), {"stream": lambda *a, **k: iter([b""]), "read": lambda *a, **k: b""})())

botocore.httpsession.URLLib3Session.send = fake_send
c = make_client(Endpoint("stub", "http://127.0.0.1:9"))
for _ in range(500):
    c.put_object(Bucket="b", Key="k", Body=b"x" * 37, IfNoneMatch="*")
times, before = [], []
for _ in range(20000):
    t = time.perf_counter(); c.put_object(Bucket="b", Key="k", Body=b"x" * 37, IfNoneMatch="*"); times.append((time.perf_counter() - t) * 1000); before.append((SENT[0] - t) * 1000)
times.sort(); before.sort()
import boto3
print(f"boto3 {boto3.__version__}; n={len(times)}; median {statistics.median(times):.3f} ms; p25 {times[len(times)//4]:.3f}; p75 {times[3*len(times)//4]:.3f}; p99 {times[int(.99*len(times))]:.3f}")
print(f"until the request is handed to the HTTP layer: median {statistics.median(before):.3f} ms; p25 {before[len(before)//4]:.3f}; p75 {before[3*len(before)//4]:.3f}")
