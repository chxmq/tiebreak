"""A minimal S3-like server used ONLY to validate the harness (positive and negative controls).

mode="correct": the conditional check and the write happen atomically under one lock.
mode="racy":    check, then a short pause, then write (check-then-write race): passes any single-client test but
                lets concurrent writers both win. This is the failure class the harness must detect.
Supports: ListBuckets, CreateBucket, PutObject and CompleteMultipartUpload (If-None-Match: * and If-Match <etag>),
GetObject, HeadObject, DeleteObject (If-Match), and the multipart calls needed for a one-part upload. Status codes
follow Amazon S3: If-Match on a missing key is refused with 404, If-Match with another ETag with 412.

Persistence, for the crash-injection controls (run as a separate process: python -m tiebreak.core.toy_s3):
  --persist DIR                 every write is on disk (temp file, fsync, atomic rename) BEFORE it becomes visible to
                                readers and before it is acknowledged
  --persist DIR --lossy-delay S  writes are acknowledged first and reach the disk S seconds later, in the order they
                                were made, so a process kill loses the writes acknowledged in the last S seconds.
                                The crash harness must detect this.
No authentication. It listens on 127.0.0.1 only and answers only requests whose Host header names this machine.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import queue
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse
from xml.sax.saxutils import escape

MAX_BODY = 64 * 1024 * 1024  # larger requests are refused; this is a test double, not a store


class _Server(ThreadingHTTPServer):
    request_queue_size = 128  # the default backlog of 5 refused bursts of 8+ connections
    daemon_threads = True


def _xml_error(code: str, message: str) -> bytes:
    return f'<?xml version="1.0" encoding="UTF-8"?><Error><Code>{code}</Code><Message>{message}</Message></Error>'.encode()


class ToyS3:
    def __init__(self, mode: str = "correct", race_window_s: float = 0.01, port: int = 0,
                 persist_dir: str | None = None, lossy_delay_s: float = 0.0):
        assert mode in ("correct", "racy")
        self.mode = mode
        self.race_window_s = race_window_s
        self.port = port
        self.persist_dir = persist_dir
        self.lossy_delay_s = lossy_delay_s
        self.objects: dict[tuple[str, str], tuple[bytes, str]] = {}
        self.buckets: set[str] = set()
        self.uploads: dict[str, dict[int, bytes]] = {}  # multipart upload id -> part number -> bytes
        self.lock = threading.Lock()
        self._server: ThreadingHTTPServer | None = None
        self.endpoint = ""
        self._late: queue.Queue = queue.Queue()  # lossy mode: (time due, bucket, key, value), applied in order
        if persist_dir:
            self._load()
            if lossy_delay_s > 0:
                threading.Thread(target=self._write_late, daemon=True).start()

    # ---- persistence (crash-injection controls only)
    def _path(self, bucket: str, key: str) -> str:
        return os.path.join(self.persist_dir, hashlib.sha1(f"{bucket}/{key}".encode()).hexdigest() + ".json")

    def _load(self) -> None:
        os.makedirs(self.persist_dir, exist_ok=True)
        for name in os.listdir(self.persist_dir):
            if name.endswith(".tmp"):  # a write that was cut off before its rename: never visible, so discard it
                os.unlink(os.path.join(self.persist_dir, name))
                continue
            if not name.endswith(".json"):
                continue
            d = json.load(open(os.path.join(self.persist_dir, name)))
            self.buckets.add(d["bucket"])
            if d.get("key") is not None:
                self.objects[(d["bucket"], d["key"])] = (base64.b64decode(d["body"]), d["etag"])

    def _to_disk(self, bucket: str, key: str | None, value: tuple[bytes, str] | None) -> None:
        path = self._path(bucket, key if key is not None else "\x00bucket")
        if value is None and key is not None:
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass
            return
        rec = {"bucket": bucket, "key": key}
        if value is not None:
            rec.update(body=base64.b64encode(value[0]).decode(), etag=value[1])
        tmp = f"{path}.{uuid.uuid4().hex}.tmp"
        with open(tmp, "w") as f:
            json.dump(rec, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)

    def persist(self, bucket: str, key: str | None, value: tuple[bytes, str] | None) -> None:
        """Called BEFORE the in-memory state changes. Durable mode writes to disk first, so nothing a reader can see
        or a client was told about can be lost by a kill. Lossy mode returns at once and writes later, which is the
        defect the crash harness has to catch."""
        if not self.persist_dir:
            return
        if self.lossy_delay_s > 0 and key is not None:  # bucket creation is always durable; only object writes lag
            self._late.put((time.monotonic() + self.lossy_delay_s, bucket, key, value))
        else:
            self._to_disk(bucket, key, value)

    def _write_late(self) -> None:
        """Lossy mode: one thread applies the delayed writes in the order they were made (separate timers could run
        out of order and leave the disk in a state the server never had)."""
        while True:
            due, bucket, key, value = self._late.get()
            time.sleep(max(0.0, due - time.monotonic()))
            self._to_disk(bucket, key, value)

    def _set(self, bucket: str, key: str, value: tuple[bytes, str] | None) -> None:
        """Store or remove one object: disk first, then memory."""
        self.persist(bucket, key, value)
        if value is None:
            self.objects.pop((bucket, key), None)
        else:
            self.objects[(bucket, key)] = value

    def _read(self, bucket: str, key: str) -> tuple[bytes, str] | None:
        """What a reader sees. The correct server reads under the lock, so a write is seen only once it is complete
        (and, in durable mode, on disk). The racy server reads without it."""
        if self.mode == "correct":
            with self.lock:
                return self.objects.get((bucket, key))
        return self.objects.get((bucket, key))

    def _handler(self):
        outer = self

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *a):  # silence
                pass

            def _local(self) -> bool:
                """Refuse requests that reached this port under another host name (a web page using DNS rebinding)."""
                host = (self.headers.get("Host") or "").rsplit(":", 1)[0].strip("[]")
                if host in ("127.0.0.1", "localhost", "::1"):
                    return True
                self._send(403, _xml_error("AccessDenied", "this test server answers local requests only"))
                return False

            def _body(self) -> bytes | None:
                n = int(self.headers.get("Content-Length", "0") or 0)
                if n > MAX_BODY:
                    self.close_connection = True
                    self._send(400, _xml_error("EntityTooLarge", "request body too large for the test server"))
                    return None
                return self.rfile.read(n) if n else b""

            def _send(self, status: int, body: bytes = b"", headers: dict | None = None, length: int | None = None):
                self.send_response(status)
                for k, v in (headers or {}).items():
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(body) if length is None else length))
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(body)

            def _split(self):
                parts = unquote(urlparse(self.path).path).lstrip("/").split("/", 1)
                return parts[0], (parts[1] if len(parts) > 1 else "")

            def _query(self) -> dict:
                return {k: v[0] for k, v in parse_qs(urlparse(self.path).query, keep_blank_values=True).items()}

            def _conditional_store(self, bucket: str, key: str, body: bytes, etag: str):
                """The conditional check and the write, atomically ("correct") or check-then-write ("racy").
                Returns None on success, or (status, error body)."""
                inm = self.headers.get("If-None-Match")
                im = self.headers.get("If-Match")

                def check() -> tuple[int, bytes] | None:
                    cur = outer.objects.get((bucket, key))
                    if inm == "*" and cur is not None:
                        return 412, _xml_error("PreconditionFailed", "object exists")
                    if im is not None:
                        if cur is None:
                            return 404, _xml_error("NoSuchKey", "no such key")
                        if cur[1].strip('"') != im.strip('"'):
                            return 412, _xml_error("PreconditionFailed", "etag mismatch")
                    return None

                if outer.mode == "correct":
                    with outer.lock:
                        err = check()
                        if err:
                            return err
                        outer._set(bucket, key, (body, etag))
                else:
                    err = check()  # check ...
                    if err:
                        return err
                    time.sleep(outer.race_window_s)  # ... window in which others also pass the check ...
                    outer._set(bucket, key, (body, etag))  # ... then write (last writer silently wins)
                return None

            def do_PUT(self):
                if not self._local():
                    return
                bucket, key = self._split()
                body = self._body()
                if body is None:
                    return
                if not key:
                    outer.persist(bucket, None, None)
                    outer.buckets.add(bucket)
                    return self._send(200, b"", {"Location": f"/{bucket}"})
                if bucket not in outer.buckets:
                    return self._send(404, _xml_error("NoSuchBucket", "no such bucket"))
                q = self._query()
                if "uploadId" in q and "partNumber" in q:  # UploadPart
                    parts = outer.uploads.get(q["uploadId"])
                    if parts is None:
                        return self._send(404, _xml_error("NoSuchUpload", "no such upload"))
                    parts[int(q["partNumber"])] = body
                    return self._send(200, b"", {"ETag": '"' + hashlib.md5(body).hexdigest() + '"'})
                etag = '"' + hashlib.md5(body).hexdigest() + '"'
                err = self._conditional_store(bucket, key, body, etag)
                if err:
                    return self._send(err[0], err[1])
                return self._send(200, b"", {"ETag": etag})

            def do_POST(self):
                if not self._local() or self._body() is None:
                    return
                bucket, key = self._split()
                q = self._query()
                if bucket not in outer.buckets:
                    return self._send(404, _xml_error("NoSuchBucket", "no such bucket"))
                if "uploads" in q:  # CreateMultipartUpload
                    uid = uuid.uuid4().hex
                    outer.uploads[uid] = {}
                    xml = (f'<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult>'
                           f"<Bucket>{escape(bucket)}</Bucket><Key>{escape(key)}</Key><UploadId>{uid}</UploadId>"
                           f"</InitiateMultipartUploadResult>").encode()
                    return self._send(200, xml, {"Content-Type": "application/xml"})
                if "uploadId" in q:  # CompleteMultipartUpload: the condition is evaluated here
                    parts = outer.uploads.pop(q["uploadId"], None)  # taken out first: an upload completes only once
                    if parts is None:
                        return self._send(404, _xml_error("NoSuchUpload", "no such upload"))
                    ordered = [parts[i] for i in sorted(parts)]
                    body = b"".join(ordered)
                    digest = hashlib.md5(b"".join(hashlib.md5(p).digest() for p in ordered)).hexdigest()
                    etag = f'"{digest}-{len(ordered)}"'
                    err = self._conditional_store(bucket, key, body, etag)
                    if err:
                        outer.uploads[q["uploadId"]] = parts  # refused: the upload stays open, as on S3
                        return self._send(err[0], err[1])
                    xml = (f'<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult>'
                           f"<Bucket>{escape(bucket)}</Bucket><Key>{escape(key)}</Key><ETag>{etag}</ETag>"
                           f"</CompleteMultipartUploadResult>").encode()
                    return self._send(200, xml, {"Content-Type": "application/xml"})
                return self._send(400, _xml_error("InvalidRequest", "unsupported POST"))

            def do_GET(self):
                if not self._local():
                    return
                bucket, key = self._split()
                if not bucket:  # ListBuckets (used by the launcher's readiness check)
                    items = "".join(f"<Bucket><Name>{escape(b)}</Name></Bucket>" for b in sorted(outer.buckets))
                    xml = ('<?xml version="1.0" encoding="UTF-8"?><ListAllMyBucketsResult><Owner><ID>toy</ID></Owner>'
                           f"<Buckets>{items}</Buckets></ListAllMyBucketsResult>").encode()
                    return self._send(200, xml, {"Content-Type": "application/xml"})
                if bucket not in outer.buckets:
                    return self._send(404, _xml_error("NoSuchBucket", "no such bucket"))
                if not key:  # HeadBucket / ListObjects: the bucket exists (the listing itself is not implemented)
                    xml = ('<?xml version="1.0" encoding="UTF-8"?><ListBucketResult>'
                           f"<Name>{escape(bucket)}</Name><KeyCount>0</KeyCount><IsTruncated>false</IsTruncated>"
                           "</ListBucketResult>").encode()
                    return self._send(200, xml, {"Content-Type": "application/xml"})
                cur = outer._read(bucket, key)
                if cur is None:
                    return self._send(404, _xml_error("NoSuchKey", "no such key"))
                return self._send(200, cur[0], {"ETag": cur[1], "Content-Type": "application/octet-stream"})

            def do_DELETE(self):
                if not self._local():
                    return
                bucket, key = self._split()
                q = self._query()
                if "uploadId" in q:  # AbortMultipartUpload
                    outer.uploads.pop(q["uploadId"], None)
                    return self._send(204)
                if bucket not in outer.buckets:
                    return self._send(404, _xml_error("NoSuchBucket", "no such bucket"))
                im = self.headers.get("If-Match")

                def check():
                    cur = outer.objects.get((bucket, key))
                    if im is not None:
                        if cur is None:  # as on Amazon S3: a conditional delete of a missing object is a 404
                            return 404, _xml_error("NoSuchKey", "no such key")
                        if cur[1].strip('"') != im.strip('"'):
                            return 412, _xml_error("PreconditionFailed", "etag mismatch")
                    return None

                if outer.mode == "correct":
                    with outer.lock:
                        err = check()
                        if err:
                            return self._send(*err)
                        outer._set(bucket, key, None)
                else:
                    err = check()
                    if err:
                        return self._send(*err)
                    time.sleep(outer.race_window_s)
                    outer._set(bucket, key, None)
                return self._send(204)

            def do_HEAD(self):
                if not self._local():
                    return
                bucket, key = self._split()
                if bucket not in outer.buckets:
                    return self._send(404)
                if not key:  # HeadBucket
                    return self._send(200)
                cur = outer._read(bucket, key)
                if cur is None:
                    return self._send(404)
                return self._send(200, b"", {"ETag": cur[1]}, length=len(cur[0]))

        return H

    def start(self) -> "ToyS3":
        self._server = _Server(("127.0.0.1", self.port), self._handler())
        threading.Thread(target=self._server.serve_forever, daemon=True).start()
        self.endpoint = f"http://127.0.0.1:{self._server.server_address[1]}"
        return self

    def stop(self) -> None:
        if self._server:
            self._server.shutdown()
            self._server.server_close()

    def __enter__(self):
        return self.start()

    def __exit__(self, *exc):
        self.stop()


def main() -> int:
    """Run the toy server as its own process (crash-injection controls): it is killed and restarted by the harness."""
    import argparse

    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--mode", default="correct", choices=["correct", "racy"])
    ap.add_argument("--persist", required=True, help="directory holding the persisted objects")
    ap.add_argument("--lossy-delay", type=float, default=0.0,
                    help="seconds between acknowledging a write and writing it to disk (0 = durable)")
    args = ap.parse_args()
    toy = ToyS3(args.mode, port=args.port, persist_dir=args.persist, lossy_delay_s=args.lossy_delay).start()
    print(f"toy S3 listening on {toy.endpoint} (persist={args.persist}, lossy_delay={args.lossy_delay})", flush=True)
    try:
        threading.Event().wait()
    except KeyboardInterrupt:
        toy.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
