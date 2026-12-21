"""Start local S3-compatible stores as throwaway processes (127.0.0.1 only, fresh data dir each run).

What a store process gets. The binaries are third-party code (package-manager builds, or builds of an upstream
branch), so they are started with a minimal environment: PATH, the locale, a temporary directory, and HOME pointing at
the run's own directory. Nothing else from the caller's environment (cloud credentials, tokens) is passed on. They
still run as the current user. Setting TIEBREAK_SANDBOX=1 on macOS additionally wraps native stores in a
sandbox-exec profile that denies access to credential folders, writes outside the run directory and network traffic
other than loopback (docs: SECURITY.md); it is off by default so that measurements are taken on unwrapped processes.

Every started store records what it is by content: the SHA-256 of the binary, or the image id and digests.
"""

from __future__ import annotations

import atexit
import hashlib
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from dataclasses import dataclass, field

from .race import Endpoint, make_client

from .paths import BIN_DIR, BUILD, ROOT, RUN_DIR  # noqa: F401
ACCESS, SECRET = "ismtest", "ismtest-secret-1234"  # local throwaway credentials, never used anywhere real
PASS_ENV = ("PATH", "LANG", "LC_ALL", "TMPDIR")  # the only variables a store process inherits
DOCKER_ENV = ("HOME", "DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_CONFIG")  # the docker CLI needs its own settings


class StoreUnavailable(RuntimeError):
    """The store cannot be started on this machine (binary or image missing, port taken)."""


@dataclass
class Store:
    name: str
    endpoint: Endpoint
    version: str
    proc: subprocess.Popen
    datadir: str
    log: str
    cmd: list | None = None
    env: dict | None = None
    container: str | None = None  # docker container to remove on stop
    extra_dir: str | None = None  # a second directory created by the launcher (removed on stop)
    build: dict = field(default_factory=dict)  # what was run, by content (binary hash or image id)


_LIVE: dict[int, "Store | subprocess.Popen"] = {}  # everything started and not yet stopped, for cleanup at exit


def _base_env(home: str, docker: bool = False) -> dict:
    env = {k: os.environ[k] for k in PASS_ENV if k in os.environ}
    if docker:
        env.update({k: os.environ[k] for k in DOCKER_ENV if k in os.environ})
    else:
        env["HOME"] = home
    return env


def _holder(port: int) -> str:
    """Name of the process listening on a port, for the error message (best effort)."""
    try:
        out = subprocess.run(["lsof", "-nP", f"-iTCP:{port}", "-sTCP:LISTEN"], capture_output=True, text=True,
                             timeout=10).stdout.splitlines()
        return out[1].split()[0] + " (pid " + out[1].split()[1] + ")" if len(out) > 1 else "unknown process"
    except Exception:  # noqa: BLE001
        return "unknown process"


def _ensure_free(*ports: int, wait: float = 20.0) -> None:
    """Refuse to start a store on a port that is already taken: the readiness check would otherwise succeed against
    whatever server already listens there (e.g. a different build of the same store), and results would be
    misattributed. A port that a store stopped a moment ago may need a few seconds to be released, so wait briefly."""
    import socket
    deadline = time.time() + wait
    while True:
        busy = []
        for port in ports:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                if sock.connect_ex(("127.0.0.1", port)) == 0:
                    busy.append(port)
        if not busy:
            return
        if time.time() > deadline:
            raise StoreUnavailable(f"port {busy[0]} is already in use by {_holder(busy[0])}: "
                                   "is another store still running?")
        time.sleep(1)


def _fresh_dir(name: str) -> str:
    """A new, private run directory. mkdtemp never reuses an existing one, so two starts in the same second cannot
    share (and later delete) each other's data."""
    os.makedirs(RUN_DIR, exist_ok=True)
    return tempfile.mkdtemp(prefix=f"{name}-{int(time.time())}-", dir=RUN_DIR)


def _wait_ready(ep: Endpoint, proc: subprocess.Popen, timeout: float = 90.0) -> None:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        if proc.poll() is not None:
            raise StoreUnavailable(f"{ep.name} exited early with code {proc.returncode}")
        try:
            make_client(ep).list_buckets()
            return
        except Exception as exc:  # noqa: BLE001
            last = exc
            time.sleep(0.5)
    try:  # do not leave an orphaned server holding the port
        os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
    except Exception:  # noqa: BLE001
        pass
    raise StoreUnavailable(f"{ep.name} not ready after {timeout}s: {type(last).__name__}")


_LAUNCH: dict[int, tuple[list, dict, str]] = {}


def _sandboxed(cmd: list[str], rundir: str) -> list[str]:
    """Wrap a native store command in a macOS sandbox profile when TIEBREAK_SANDBOX=1 (see the module docstring)."""
    if os.environ.get("TIEBREAK_SANDBOX") != "1" or sys.platform != "darwin" or cmd[0] == "docker":
        return cmd
    home = os.path.expanduser("~")
    secret = " ".join(f'(subpath "{home}/{d}")' for d in (".aws", ".ssh", ".config", ".claude", ".gnupg", ".docker",
                                                          ".netrc", "Library/Keychains", "Library/Cookies"))
    writable = " ".join(f'(subpath "{os.path.realpath(d)}")' for d in (rundir, RUN_DIR, tempfile.gettempdir()))
    profile = ("(version 1)(allow default)"
               f"(deny file-read* file-write* {secret})"
               f'(deny file-write* (subpath "{home}"))'
               f"(allow file-write* {writable})"
               '(deny network-outbound (remote ip "*:*"))(allow network-outbound (remote ip "localhost:*"))')
    return ["/usr/bin/sandbox-exec", "-p", profile, *cmd]


def _popen(cmd: list[str], env: dict, logpath: str) -> subprocess.Popen:
    rundir = os.path.dirname(logpath)
    full_env = {**_base_env(rundir, docker=cmd[0] == "docker"), **env}
    with open(logpath, "ab") as log:  # the child keeps its own copy of the descriptor
        try:
            p = subprocess.Popen(_sandboxed(cmd, rundir), env=full_env, stdout=log, stderr=subprocess.STDOUT,
                                 start_new_session=True)
        except FileNotFoundError as exc:
            raise StoreUnavailable(
                f"{cmd[0]} not found. Install it, or build it with scripts/build_prefix_stores.sh, and check "
                "`python3 -m tiebreak stores`.") from exc
    _LAUNCH[p.pid] = (cmd, env, logpath)
    _LIVE[p.pid] = p
    return p


def _kill_group(proc: subprocess.Popen, sig: int) -> None:
    try:
        os.killpg(os.getpgid(proc.pid), sig)
    except (ProcessLookupError, PermissionError):
        pass


def crash_restart(store: "Store", timeout: float = 120.0, on_killed=None) -> float:
    """SIGKILL the whole server process group (no clean shutdown), restart it on the same data. Returns downtime.

    on_killed() is called right after the kill signal has been sent, before the restart. Stores in containers are
    refused: a signal to the docker client does not stop the container, so nothing would crash."""
    if store.container:
        raise StoreUnavailable(f"crash injection is not supported for container stores ({store.name})")
    cmd, env, logpath = _LAUNCH[store.proc.pid]
    t0 = time.time()
    _kill_group(store.proc, signal.SIGKILL)
    if on_killed is not None:
        on_killed()
    store.proc.wait(timeout=30)
    _LIVE.pop(store.proc.pid, None)
    time.sleep(0.5)
    store.proc = _popen(cmd, env, logpath)
    _LIVE[store.proc.pid] = store
    _wait_ready(store.endpoint, store.proc, timeout=timeout)
    return time.time() - t0


_HASHES: dict[str, str] = {}


def _binary_info(binary: str) -> dict:
    """Identify a native store binary by content. The path is recorded without the home directory."""
    path = shutil.which(binary) or binary
    real = os.path.realpath(path)
    if real not in _HASHES:
        h = hashlib.sha256()
        try:
            with open(real, "rb") as f:
                for chunk in iter(lambda: f.read(1 << 20), b""):
                    h.update(chunk)
            _HASHES[real] = h.hexdigest()
        except OSError:
            _HASHES[real] = "unreadable"
    shown = os.path.relpath(real, ROOT) if real.startswith(ROOT + os.sep) else real.replace(os.path.expanduser("~"), "~")
    return {"kind": "native", "binary": shown, "sha256": _HASHES[real]}


def _probe(cmd: list[str], rundir: str, extra_env: dict | None = None) -> str:
    """Output of a short helper command of the store (version probes, admin CLI), with the same minimal environment."""
    try:
        return subprocess.run(cmd, env={**_base_env(rundir), **(extra_env or {})}, capture_output=True, text=True,
                              timeout=60).stdout
    except Exception:  # noqa: BLE001
        return ""


def _register(store: Store) -> Store:
    _LIVE[store.proc.pid] = store
    return store


def start_minio(port: int = 19101, binary: str = "minio", version: str = "current") -> Store:
    _ensure_free(port, port + 1)
    d = _fresh_dir("minio")
    cmd = [binary, "server", os.path.join(d, "data"), "--address", f"127.0.0.1:{port}", "--console-address", f"127.0.0.1:{port + 1}"]
    proc = _popen(cmd, {"MINIO_ROOT_USER": ACCESS, "MINIO_ROOT_PASSWORD": SECRET, "MINIO_BROWSER": "off"}, os.path.join(d, "server.log"))
    ep = Endpoint("minio", f"http://127.0.0.1:{port}", ACCESS, SECRET)
    _wait_ready(ep, proc)
    ver = _probe([binary, "--version"], d).split()[2:3]
    return _register(Store("minio", ep, ver[0] if ver else version, proc, d, os.path.join(d, "server.log"),
                           build=_binary_info(binary)))


# weed mini: S3, master, volume, filer, and the three extra listeners it opens, plus the gRPC ports (+10000)
SEAWEED_PORTS = (9333, 9340, 8888, 8181, 7333, 19333, 19340, 18888)


def start_seaweed(s3_port: int = 8333, binary: str = "weed", version: str = "current", admin_identity: bool = True) -> Store:
    _ensure_free(s3_port, s3_port + 10000, *SEAWEED_PORTS)
    d = _fresh_dir("seaweedfs")
    cmd = [binary, "mini", f"-dir={os.path.join(d, 'data')}", "-ip=127.0.0.1", "-ip.bind=127.0.0.1", f"-s3.port={s3_port}", "-admin.ui=false"]
    if admin_identity:  # an explicit admin identity (needed e.g. for x-amz-bypass-governance-retention)
        cfg = os.path.join(d, "s3.json")
        with open(cfg, "w") as f:
            json.dump({"identities": [{"name": "ism-admin", "credentials": [{"accessKey": ACCESS, "secretKey": SECRET}],
                                       "actions": ["Admin", "Read", "Write", "List", "Tagging"]}]}, f)
        os.chmod(cfg, 0o600)
        cmd.append(f"-s3.config={cfg}")
    os.makedirs(os.path.join(d, "data"), exist_ok=True)
    proc = _popen(cmd, {}, os.path.join(d, "server.log"))
    ep = Endpoint("seaweedfs", f"http://127.0.0.1:{s3_port}", ACCESS, SECRET)
    _wait_ready(ep, proc, timeout=120)
    out = _probe([binary, "version"], d)
    m = re.search(r"\b(\d+\.\d+)\b", out.replace("30GB", ""))
    reported = m.group(1) if m else "unknown"
    # `weed version` prints only the release line (4.53 for the release and for both fix builds), so the build label
    # (branch or tag and commit) is kept next to it: results must be attributable to an exact build.
    ver = reported if version == "current" else f"{reported} [{version}]"
    return _register(Store("seaweedfs", ep, ver, proc, d, os.path.join(d, "server.log"), build=_binary_info(binary)))


def start_minio_pools(port: int = 19111, binary: str = "minio", version: str = "current", pools: int = 2,
                      drives: int = 4) -> Store:
    """Single-node MinIO with several server pools (the standard expansion layout), all on 127.0.0.1."""
    _ensure_free(port, port + 1)
    d = _fresh_dir("minio-pools")
    # MinIO's drive-ellipsis syntax cannot handle a space in the path (a project folder may have one), so the drives
    # live in a private temporary directory without spaces. It is created here (never a predictable or pre-existing
    # path) and removed by stop() by its own name, not by following a link found on disk.
    base = os.environ.get("TIEBREAK_NOSPACE_DIR") or tempfile.gettempdir()
    if " " in base:
        raise StoreUnavailable(f"MinIO pools need a path without spaces; set TIEBREAK_NOSPACE_DIR (got {base!r})")
    os.makedirs(base, exist_ok=True)
    drv = tempfile.mkdtemp(prefix="tiebreak-minio-pools-", dir=base)
    args = []
    for p in range(1, pools + 1):
        for i in range(1, drives + 1):
            os.makedirs(os.path.join(drv, f"p{p}", f"d{i}"), exist_ok=True)
        # multi-pool layouts must be given as URLs, even on one node
        args.append(f"http://127.0.0.1:{port}" + os.path.join(drv, f"p{p}", f"d{{1...{drives}}}"))
    cmd = [binary, "server", *args, "--address", f"127.0.0.1:{port}", "--console-address", f"127.0.0.1:{port + 1}"]
    # MINIO_CI_CD=on lets a test deployment use drives on the root disk (otherwise refused as "drive not found")
    proc = _popen(cmd, {"MINIO_ROOT_USER": ACCESS, "MINIO_ROOT_PASSWORD": SECRET, "MINIO_BROWSER": "off",
                        "MINIO_CI_CD": "on"}, os.path.join(d, "server.log"))
    ep = Endpoint("minio-pools", f"http://127.0.0.1:{port}", ACCESS, SECRET)
    try:
        _wait_ready(ep, proc, timeout=120)
    except Exception:
        shutil.rmtree(drv, ignore_errors=True)
        raise
    ver = _probe([binary, "--version"], d).split()[2:3]
    return _register(Store("minio-pools", ep, (ver[0] if ver else version) + f" ({pools} pools x {drives} drives)",
                           proc, d, os.path.join(d, "server.log"), extra_dir=drv, build=_binary_info(binary)))


GARAGE_KEY_ID ="GK" + "1" * 24  # local throwaway key in Garage's required format, never used anywhere real
GARAGE_SECRET = "a" * 64


def start_garage(s3_port: int = 3900, binary: str = "garage", version: str = "current") -> Store:
    _ensure_free(s3_port, s3_port + 1, s3_port + 3)
    d = _fresh_dir("garage")
    conf = os.path.join(d, "garage.toml")
    with open(conf, "w") as f:
        f.write(
            f'metadata_dir = "{d}/data/meta"\ndata_dir = "{d}/data/data"\ndb_engine = "sqlite"\n'
            f'replication_factor = 1\nrpc_bind_addr = "127.0.0.1:{s3_port + 1}"\n'
            # a fresh RPC secret per run: the RPC port is loopback-only, but no other local process should join it
            f'rpc_public_addr = "127.0.0.1:{s3_port + 1}"\nrpc_secret = "{os.urandom(32).hex()}"\n'
            f'[s3_api]\ns3_region = "us-east-1"\napi_bind_addr = "127.0.0.1:{s3_port}"\n'
            f'[admin]\napi_bind_addr = "127.0.0.1:{s3_port + 3}"\n'
        )
    os.chmod(conf, 0o600)
    os.makedirs(os.path.join(d, "data"), exist_ok=True)
    env = {"GARAGE_CONFIG_FILE": conf}
    proc = _popen([binary, "server"], env, os.path.join(d, "server.log"))

    def g(*args: str) -> str:
        return subprocess.run([binary, *args], env={**_base_env(d), **env}, capture_output=True, text=True, check=True,
                              timeout=60).stdout

    deadline = time.time() + 60
    node = None
    while time.time() < deadline and node is None:
        try:
            node = g("node", "id", "-q").strip().split("@")[0]
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            time.sleep(0.5)
    if node is None:
        _kill_group(proc, signal.SIGKILL)
        raise StoreUnavailable("garage did not start")
    g("layout", "assign", "-z", "dc1", "-c", "2G", node)
    g("layout", "apply", "--version", "1")
    g("key", "import", "--yes", "-n", "ismtest", GARAGE_KEY_ID, GARAGE_SECRET)
    g("key", "allow", "--create-bucket", GARAGE_KEY_ID)
    ep = Endpoint("garage", f"http://127.0.0.1:{s3_port}", GARAGE_KEY_ID, GARAGE_SECRET)
    _wait_ready(ep, proc)
    ver = _probe([binary, "--version"], d).split()
    return _register(Store("garage", ep, ver[1] if len(ver) > 1 else version, proc, d, os.path.join(d, "server.log"),
                           build=_binary_info(binary)))


def start_versity(port: int = 7070, binary: str = "versitygw", version: str = "current") -> Store:
    """Versity S3 Gateway with the POSIX backend (data and versions in local directories)."""
    _ensure_free(port)
    d = _fresh_dir("versity")
    data, vers = os.path.join(d, "data", "buckets"), os.path.join(d, "data", "versions")
    os.makedirs(data, exist_ok=True)
    os.makedirs(vers, exist_ok=True)
    cmd = [binary, "--port", f"127.0.0.1:{port}", "--access", ACCESS, "--secret", SECRET,
           "posix", "--versioning-dir", vers, data]
    proc = _popen(cmd, {}, os.path.join(d, "server.log"))
    ep = Endpoint("versity", f"http://127.0.0.1:{port}", ACCESS, SECRET)
    _wait_ready(ep, proc)
    out = _probe([binary, "--version"], d)
    ver = next((ln.split(":", 1)[1].strip() for ln in out.splitlines() if ln.strip().startswith("Version")), version)
    return _register(Store("versity", ep, ver, proc, d, os.path.join(d, "server.log"), cmd=cmd,
                           build=_binary_info(binary)))


def _image_info(image: str) -> dict:
    """Identify a container image by content (id and registry digests), not by its tag, which can be moved."""
    try:
        out = subprocess.run(["docker", "image", "inspect", "--format",
                              "{{.Id}} {{json .RepoDigests}} {{.Architecture}}", image],
                             capture_output=True, text=True, timeout=30).stdout.split(" ", 2)
        return {"kind": "image", "image": image, "image_id": out[0], "repo_digests": json.loads(out[1]),
                "architecture": out[2].strip()}
    except Exception:  # noqa: BLE001
        return {"kind": "image", "image": image, "image_id": "unknown"}


def start_docker_store(name: str, image: str, port: int, container_port: int, env: dict, version: str,
                       platform: str | None = None, args: list | None = None, timeout: float = 180,
                       docker_opts: list | None = None) -> Store:
    """Run an S3 store image in the foreground (so the harness owns the process), bound to 127.0.0.1 only."""
    _ensure_free(port)
    d = _fresh_dir(name)
    cname = f"ism-{os.path.basename(d)}"
    subprocess.run(["docker", "rm", "-f", cname], capture_output=True, timeout=60)
    cmd = ["docker", "run", "--rm", "--name", cname, "--label", "tiebreak=1", "-p", f"127.0.0.1:{port}:{container_port}"]
    if platform:
        cmd += ["--platform", platform]
    for k, v in env.items():
        cmd += ["-e", f"{k}={v}"]
    cmd += (docker_opts or []) + [image] + (args or [])
    proc = _popen(cmd, {}, os.path.join(d, "server.log"))
    ep = Endpoint(name, f"http://127.0.0.1:{port}", env.get("_ak", ACCESS), env.get("_sk", SECRET))
    store = Store(name, ep, version, proc, d, os.path.join(d, "server.log"), cmd=cmd, container=cname)
    _LIVE[proc.pid] = store
    try:
        _wait_ready(ep, proc, timeout=timeout)
    except Exception:
        subprocess.run(["docker", "rm", "-f", cname], capture_output=True, timeout=60)
        _LIVE.pop(proc.pid, None)
        raise
    store.build = _image_info(image)
    return store


def start_rustfs(tag: str = "1.0.5", port: int = 9100) -> Store:
    return start_docker_store("rustfs", f"rustfs/rustfs:{tag}", port, 9000,
                              {"RUSTFS_ACCESS_KEY": ACCESS, "RUSTFS_SECRET_KEY": SECRET}, f"RustFS {tag}")


def start_cloudserver(tag: str = "9.5.5", port: int = 8010) -> Store:
    # official image is amd64-only: native on an x86-64 host, emulated elsewhere (slower; timing differs from native)
    native = os.uname().machine in ("x86_64", "amd64")
    return start_docker_store("cloudserver", f"ghcr.io/scality/cloudserver:{tag}", port, 8000,
                              {"SCALITY_ACCESS_KEY_ID": ACCESS, "SCALITY_SECRET_ACCESS_KEY": SECRET,
                               "REMOTE_MANAGEMENT_DISABLE": "1", "S3BACKEND": "mem", "S3METADATA": "mem",
                               "S3DATA": "mem"},
                              f"CloudServer {tag}" + ("" if native else " (amd64 emulated)"), platform="linux/amd64",
                              timeout=300)


def start_ceph(tag: str = "v21.2.0", port: int = 8020) -> Store:
    """Ceph RGW backed by a real (single-OSD, memstore) RADOS cluster in one container: docker/ceph-micro-cluster.sh."""
    script = os.path.join(ROOT, "docker", "ceph-micro-cluster.sh")
    return start_docker_store("ceph", f"quay.io/ceph/ceph:{tag}", port, 8000, {}, f"Ceph RGW {tag} (RADOS, 1 OSD)",
                              args=["/micro.sh", ACCESS, SECRET], timeout=240,
                              docker_opts=["--entrypoint", "bash", "-v", f"{script}:/micro.sh:ro"])


TOY_LOSSY_DELAY_S = 0.1  # shorter than the time before the kill (0.12 to 0.28 s), so only the last writes are lost


def start_toy(port: int = 18555, lossy: bool = False, mode: str = "correct") -> Store:
    """The toy S3 server as a separate process with on-disk state: the positive and negative control of the crash
    experiment. lossy=True acknowledges writes a tenth of a second before they reach the disk."""
    _ensure_free(port)
    name = "toy-lossy" if lossy else "toy-durable"
    d = _fresh_dir(name)
    data = os.path.join(d, "data")
    os.makedirs(data, exist_ok=True)
    cmd = [sys.executable, "-m", "tiebreak.core.toy_s3", "--port", str(port), "--mode", mode, "--persist", data]
    if lossy:
        cmd += ["--lossy-delay", str(TOY_LOSSY_DELAY_S)]
    proc = _popen(cmd, {"PYTHONPATH": ROOT, "PYTHONDONTWRITEBYTECODE": "1"}, os.path.join(d, "server.log"))
    ep = Endpoint(name, f"http://127.0.0.1:{port}", ACCESS, SECRET)
    _wait_ready(ep, proc, timeout=30)
    what = (f"acknowledges {TOY_LOSSY_DELAY_S} s before persisting" if lossy else "persists before acknowledging")
    return _register(Store(name, ep, f"toy server ({what})", proc, d, os.path.join(d, "server.log"),
                           build={"kind": "toy", "module": "tiebreak.core.toy_s3"}))


def stop(store: Store, keep_logs: bool = True) -> None:
    if store.container:
        subprocess.run(["docker", "rm", "-f", store.container], capture_output=True, timeout=120)
    try:
        os.killpg(os.getpgid(store.proc.pid), signal.SIGTERM)
        store.proc.wait(timeout=20)
    except Exception:  # noqa: BLE001
        _kill_group(store.proc, signal.SIGKILL)
        try:
            store.proc.wait(timeout=10)
        except Exception:  # noqa: BLE001
            pass
    _LIVE.pop(store.proc.pid, None)
    # Only directories this launcher created itself are removed, by the names it recorded. Nothing found on disk
    # (such as a symbolic link) is followed.
    data = os.path.join(store.datadir, "data")
    if os.path.islink(data):
        os.unlink(data)
    else:
        shutil.rmtree(data, ignore_errors=True)
    if store.extra_dir and os.path.basename(store.extra_dir).startswith("tiebreak-"):
        shutil.rmtree(store.extra_dir, ignore_errors=True)


def _stop_all() -> None:
    """Runs at interpreter exit: no store is left holding a port after a failed or interrupted run."""
    for item in list(_LIVE.values()):
        try:
            if isinstance(item, Store):
                stop(item)
            else:
                _kill_group(item, signal.SIGKILL)
        except Exception:  # noqa: BLE001
            pass
    _LIVE.clear()


atexit.register(_stop_all)


def _on_sigterm(signum, frame):  # turn a plain `kill` into a normal exit, so that the cleanup above runs
    raise SystemExit(128 + signum)


try:
    signal.signal(signal.SIGTERM, _on_sigterm)
except ValueError:  # not in the main thread (e.g. imported by a test runner's worker)
    pass


@contextmanager
def running(starter, **kw):
    s = starter(**kw)
    try:
        yield s
    finally:
        stop(s)


import functools  # noqa: E402

STARTERS = {
    "minio": start_minio,
    "seaweedfs": start_seaweed,
    "garage": start_garage,
    "minio-pools": start_minio_pools,
    "versity": start_versity,
    "rustfs": start_rustfs,
    "rustfs-1.0.4": functools.partial(start_rustfs, tag="1.0.4"),
    "cloudserver": start_cloudserver,
    "ceph": start_ceph,
    # controls for the crash experiment (not stores under test)
    "toy-durable": start_toy,
    "toy-lossy": functools.partial(start_toy, lossy=True),
}
CONTAINER_STORES = ("rustfs", "rustfs-1.0.4", "cloudserver", "ceph")  # cannot be crash-tested (see crash_restart)

# SeaweedFS builds made from pinned upstream source by scripts/build_prefix_stores.sh are found under
# build/bin-seaweedfs-<label>/weed and registered as "seaweedfs-<label>". 4.51 is the build without the fix for
# #12208. A build is only ever placed there by that script; nothing is fetched or built from here.
import glob as _glob  # noqa: E402

for _bin in sorted(_glob.glob(f"{BIN_DIR}/bin-seaweedfs-*/weed")):
    _label = _bin.split("bin-seaweedfs-")[1].split("/")[0]
    _sha_file = f"{BUILD}/seaweedfs-{_label}.sha"
    _sha = open(_sha_file).read().strip()[:9] if os.path.exists(_sha_file) else "unknown"
    _version = "4.51 (pre-fix #12208)" if _label == "4.51" else f"{_label} @ {_sha}"
    STARTERS[f"seaweedfs-{_label}"] = functools.partial(start_seaweed, binary=_bin, version=_version)
