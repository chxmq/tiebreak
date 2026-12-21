"""Object Lock races (tiebreak/experiments/object_lock_races.py) on Modal: one fresh container per trial.

    python3 -m modal run cloud/modal_races.py                                                  # trials 1..5, both stores
    python3 -m modal run cloud/modal_races.py --stores versity-1.12.0 --trials 1 --rounds 2    # smoke test

Nothing runs on this machine except the entrypoint: the stores are built from their release tags while the image is
built, and each trial starts its store inside its own container. Result files land in results/object_lock_races/.
The app is ephemeral (`modal run`, never deployed): it stops when the entrypoint returns.
"""

import glob
import json
import os
import pathlib
import subprocess
import sys

import modal

REPO = pathlib.Path(__file__).resolve().parent.parent
CPU = 4
GO = "go1.27.4"
GO_SHA256 = "7226736c2339719cda28fbf3a54d71aa63bcefe376e98cef00034268dab24840"  # go.dev/dl, linux-amd64 archive
SEAWEED = ("4.59", "60e76eee9075655a9020b59f1251431b2241f40a")
VERSITY = ("v1.12.0", "830eaa9e09dc69ac2c9305d27bc1682d264f83c9")
GOBUILD = "GOTOOLCHAIN=local CGO_ENABLED=0 /usr/local/go/bin/go build -trimpath"


def _clone(url: str, tag: str, commit: str, dest: str) -> str:
    return (f"git clone -q --depth 1 --branch {tag} {url} {dest} && "
            f'test "$(git -C {dest} rev-parse HEAD)" = {commit}')


image = (
    modal.Image.debian_slim(python_version="3.12")
    .apt_install("git", "curl", "ca-certificates")
    .pip_install_from_requirements(str(REPO / "requirements.lock"))
    .run_commands(
        f"curl -fsSL -o /tmp/go.tgz https://go.dev/dl/{GO}.linux-amd64.tar.gz && "
        f"echo '{GO_SHA256}  /tmp/go.tgz' | sha256sum -c - && tar -C /usr/local -xzf /tmp/go.tgz && rm /tmp/go.tgz",
        _clone("https://github.com/seaweedfs/seaweedfs", *SEAWEED, "/tmp/src-seaweedfs"),
        f"cd /tmp/src-seaweedfs && {GOBUILD} -o /opt/build/bin-seaweedfs-4.59/weed ./weed",
        f"echo {SEAWEED[1]} > /opt/build/seaweedfs-4.59.sha",
        _clone("https://github.com/versity/versitygw", *VERSITY, "/tmp/src-versitygw"),
        f'cd /tmp/src-versitygw && {GOBUILD} -ldflags "-X main.Version=1.12.0 -X main.Build={VERSITY[1][:8]}" '
        "-o /opt/build/bin-versitygw-1.12.0/versitygw ./cmd/versitygw",
        "rm -rf /usr/local/go /root/go /root/.cache/go-build /tmp/src-seaweedfs /tmp/src-versitygw",  # Go: build only
    )
    # ROOT (tiebreak/core/paths.py) becomes /opt, so BUILD = /opt/build: the .sha file is found next to the binaries
    .add_local_dir(str(REPO / "tiebreak"), "/opt/tiebreak", ignore=["**/__pycache__", "**/*.pyc"])
)

app = modal.App("tiebreak-object-lock-races", image=image)


@app.function(cpu=CPU, memory=4096, timeout=3600, max_containers=10, single_use_containers=True)
def trial(store: str, n: int, rounds: int) -> tuple:
    # a fresh environment: no PYTHONPATH from the Modal runtime, so only the image's pinned libraries are imported
    env = {k: os.environ[k] for k in ("PATH", "HOME", "LANG", "LC_ALL", "TMPDIR") if k in os.environ}
    env.update(TIEBREAK_BIN_DIR="/opt/build", TIEBREAK_RESULTS_DIR="/tmp/results", TIEBREAK_RUN_DIR="/tmp/run",
               TIEBREAK_CONTAINER="modal-gvisor", TIEBREAK_CPU_QUOTA=str(CPU),
               TIEBREAK_IMAGE=os.environ.get("MODAL_IMAGE_ID", ""))
    cmd = [sys.executable, "-m", "tiebreak.experiments.object_lock_races", "--stores", store, "--families", "protect",
           "--protect-gaps", "0", "0.5", "--rounds", str(rounds), "--sequential", "5", "--seed", str(n),
           "--tag", f"modal-{store}-trial{n}"]
    p = subprocess.run(cmd, cwd="/opt", env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    console = p.stdout + f"[exit code {p.returncode}]\n"
    logs = "".join(f"--- {f}\n{open(f, errors='replace').read()[-3000:]}\n" for f in glob.glob("/tmp/run/*/server.log"))
    files = glob.glob("/tmp/results/object_lock_races/*.json")
    if len(files) != 1:
        raise RuntimeError(f"{store} trial {n}: expected one result file, found {files}\n{console}\n{logs}")
    return store, n, os.path.basename(files[0]), pathlib.Path(files[0]).read_bytes(), console, logs


@app.local_entrypoint()
def main(stores: str = "seaweedfs-4.59,versity-1.12.0", trials: int = 5, rounds: int = 50):
    out = REPO / "results" / "object_lock_races"
    out.mkdir(parents=True, exist_ok=True)
    jobs = [(s, n, rounds) for s in stores.split(",") for n in range(1, trials + 1)]
    failed = 0
    for res in trial.starmap(jobs, return_exceptions=True, order_outputs=False):
        if isinstance(res, BaseException):
            failed += 1
            print(f"TRIAL FAILED: {type(res).__name__}: {res}", flush=True)
            continue
        store, n, name, data, console, logs = res
        with open(out / name, "xb") as f:  # never overwrite an existing result
            f.write(data)
        d = json.loads(data)
        st = d.get(store, {})
        kinds = " | ".join(f"{k}: both_ok {c.get('summary', {}).get('both_ok')}, lock_ok_version_gone "
                           f"{c.get('summary', {}).get('lock_ok_version_gone')}" for k, c in st.get("protect", {}).items())
        print(f"{store} trial{n} run={d['run']['status']} store={st.get('status')} {kinds} -> {out / name}", flush=True)
        print("    " + console.strip().replace("\n", "\n    "), flush=True)
        if st.get("status") != "complete":
            failed += 1
            print(f"    error: {st.get('error')}\n{logs}", flush=True)
    print(f"{len(jobs) - failed}/{len(jobs)} trials complete", flush=True)
