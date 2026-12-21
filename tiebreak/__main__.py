"""One entry point for Tiebreak: python3 -m tiebreak <command> [options]. Run it without arguments for help.

The commands forward to the existing modules (tiebreak.demo and tiebreak.experiments.<name>) in this same
Python process, so every runner keeps its own options. Nothing from tiebreak.core is imported at module level:
`smoke` must set TIEBREAK_RESULTS_DIR before tiebreak.core.paths is first imported.
"""

from __future__ import annotations

import ast
import difflib
import functools
import glob
import inspect
import os
import runpy
import shutil
import sys
import tempfile
import time

from .experiments._cli import bold, green, red

PROG = "python3 -m tiebreak"
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EXPERIMENTS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "experiments")
SKIP = {"pytest_stop_on_cascade"}  # a pytest plugin used by existing_suites, not a runner

OVERVIEW = f"""usage: {PROG} <command> [options]

Tiebreak tests S3-compatible object stores for two guarantees that backups rely on: conditional writes
(create only if absent, change or delete only if unchanged) and Object Lock. It runs several clients at once,
records what each one was told, and checks whether any valid order of the requests explains it.
Every store it starts runs on 127.0.0.1 with throwaway data.

first steps (no store needed):
  smoke      check the checker and the toy servers (about 5 s); results go to a temporary folder (--keep: results/)
  demo       classroom demo; start with `demo --offline`; see `demo --help`
experiments:
  list       every experiment runner: what it measures and whether it needs a store
  stores     the registered stores and whether each can start on this machine
  run        run <experiment> [options]: start one runner; `run <experiment> --help` shows its options
  recheck    recheck FILE...: re-check saved histories (*.histories.jsonl.gz) offline
  validate   full checker validation (20,000 histories); results go to results/checker_validation/

exit codes: 0 clean; 1 violation found, or a demo claim did not hold; 2 inconclusive, step could not run, or usage
error; 3 a store could not start or an unexpected error; 130 interrupted. `run` returns the runner's own exit code,
and most runners exit 0 whatever they find: read the result file they write.
Set TIEBREAK_TRACEBACK=1 to see full Python tracebacks."""

HELP = {
    "smoke": f"usage: {PROG} smoke [--keep] [checker_validation options]\n\n"
             "Runs checker_validation with --histories 2000 --rounds 5: the checker against a brute-force reference,\n"
             "then a correct and a racy toy server inside this process. Needs no store. Without --keep the result\n"
             "file goes to a new temporary folder, so results/ is not touched. Exit 0 if every check holds, 1 if not.",
    "validate": f"usage: {PROG} validate [checker_validation options]\n\n"
                "Full-size checker validation (default 20,000 histories, 20 rounds per toy cell). Needs no store.\n"
                "Writes to results/checker_validation/ (or TIEBREAK_RESULTS_DIR if set).",
    "list": f"usage: {PROG} list\n\nLists every runner in tiebreak/experiments/, read from the files at run time.",
    "stores": f"usage: {PROG} stores\n\nLists the stores registered in tiebreak/core/stores.py and whether each\n"
              "can start here (program found on PATH or at its registered path, or Docker found). Starts nothing.",
    "run": f"usage: {PROG} run <experiment> [options]\n\n"
           "Runs python -m tiebreak.experiments.<experiment> in this process.\n"
           f"`{PROG} list` shows the experiments; `run <experiment> --help` shows its options.",
    "recheck": f"usage: {PROG} recheck FILE.histories.jsonl.gz [FILE ...]\n\nRe-checks saved histories under both models"
               "\nand compares with the verdicts recorded when they were taken. Needs no store. Exit 1 if any differ.",
}


# ------------------------------------------------------------------ helpers
def _err(text: str) -> None:
    print(red(text, sys.stderr), file=sys.stderr)


def _wants_help(args: list[str]) -> bool:
    return any(a in ("-h", "--help") for a in args)


def _exit_value(exc: SystemExit) -> int:
    code = exc.code
    if code is None:
        return 0
    if isinstance(code, int):
        return code
    print(code, file=sys.stderr)  # sys.exit("message"): Python would print it and exit 1
    return 1


def forward(module: str, argv0: str, args: list[str]) -> int:
    """Run `python -m <module> <args>` in this interpreter and return its exit code. Exceptions propagate."""
    saved = sys.argv
    sys.argv = [argv0, *args]  # argv0 becomes argparse's program name in the runner's usage text
    try:
        runpy.run_module(module, run_name="__main__", alter_sys=False)
    except SystemExit as exc:
        return _exit_value(exc)
    finally:
        sys.argv = saved
    return 0


def _results_dir() -> str:
    return os.environ.get("TIEBREAK_RESULTS_DIR") or os.path.join(ROOT, "results")


def _first_sentence(doc: str) -> str:
    para = " ".join(doc.strip().split("\n\n")[0].split())
    para = para.split(" Usage:")[0].split("Usage:")[0].strip()
    for end in (". ", ".\t"):
        if end in para:
            para = para.split(end)[0] + "."
            break
    return para if len(para) <= 110 else para[:107].rsplit(" ", 1)[0].rstrip(",;:") + " ..."


def experiments() -> list[dict]:
    """Every runner module in tiebreak/experiments/, read (not imported) at run time."""
    out = []
    for path in sorted(glob.glob(os.path.join(EXPERIMENTS_DIR, "*.py"))):
        name = os.path.basename(path)[:-3]
        if name.startswith("_") or name in SKIP:
            continue
        try:
            with open(path, encoding="utf-8") as f:
                tree = ast.parse(f.read())
        except (OSError, SyntaxError) as exc:
            out.append({"name": name, "needs": "?", "about": f"(could not read: {type(exc).__name__})"})
            continue
        uses_store = any(isinstance(n, ast.ImportFrom) and (n.module or "").endswith("stores")
                         for n in ast.walk(tree))
        needs = "Amazon S3 (opt-in)" if name.startswith("aws") else "yes" if uses_store else "no"
        out.append({"name": name, "needs": needs, "about": _first_sentence(ast.get_docstring(tree) or "") or "-"})
    return out


# ------------------------------------------------------------------ commands
def cmd_list(args: list[str]) -> int:
    if _wants_help(args):
        print(HELP["list"])
        return 0
    rows = experiments()
    w = max(len(r["name"]) for r in rows)
    print(f"experiment runners: {PROG} run <name> [options]   (add --help for a runner's options)\n")
    print(f"{'name':{w}}  {'needs a store':18}  what it does")
    for r in rows:
        print(f"{r['name']:{w}}  {r['needs']:18}  {r['about']}")
    print(f"\nResults go to results/<name>/. Store names: {PROG} stores")
    return 0


_STORE_NOTES = {
    "seaweedfs": "store under test: the `weed` on PATH (builds before 4.54 lack the #12619 fix)",
    "seaweedfs-4.51": "pre-fix build for SeaweedFS #12208",
    "rustfs-1.0.4": "older release with RustFS #9081 (fixed in 1.0.5)",
    "minio-pools": "store under test: MinIO with two server pools on one node",
}


def _store_kind(name: str, kw: dict) -> str:
    label = str(kw.get("version") or kw.get("tag") or "")
    if name in _STORE_NOTES:
        return _STORE_NOTES[name]
    if name.startswith("toy-"):
        kind = "control: toy server" + (" that acknowledges before saving" if kw.get("lossy") else "")
    elif "fix" in name:
        kind = "fix build"
    elif "pre-fix" in label:
        kind = "pre-fix build"
    elif name.split("-", 1)[-1][:1].isdigit():
        kind = "pinned build"
    else:
        kind = "store under test"
    return kind + (f" ({label})" if label and label not in kind else "")


def _can_start(starter) -> tuple[bool, str]:
    """Whether the program a starter needs is present, checked with shutil.which only (nothing is started)."""
    func = starter.func if isinstance(starter, functools.partial) else starter
    kw = starter.keywords if isinstance(starter, functools.partial) else {}
    try:
        params = inspect.signature(func).parameters
    except (TypeError, ValueError):
        params = {}
    if "binary" in params:
        binary = kw.get("binary", params["binary"].default)
        found = shutil.which(str(binary))
        return (True, found) if found else (False, f"{binary} not found")
    try:
        src = inspect.getsource(func)
    except (OSError, TypeError):
        src = ""
    if "docker" in src:
        return (True, "docker found (daemon not checked)") if shutil.which("docker") else (False, "needs docker")
    if "toy_s3" in src:
        return True, "runs with this Python"
    return False, "unknown starter (not checked)"


def cmd_stores(args: list[str]) -> int:
    if _wants_help(args):
        print(HELP["stores"])
        return 0
    from .core.stores import STARTERS

    rows = []
    for name, starter in STARTERS.items():
        ok, how = _can_start(starter)
        kw = starter.keywords if isinstance(starter, functools.partial) else {}
        rows.append((name, "yes" if ok else "no", _store_kind(name, kw), how))
    w = max(len(r[0]) for r in rows)
    print("registered stores (tiebreak/core/stores.py); nothing is started by this command\n")
    print(f"{'store':{w}}  {'can start':9}  what it is; program")
    for name, ok, kind, how in rows:
        print(f"{name:{w}}  {ok:9}  {kind}; {how}")
    print("\nEach store starts on a fixed 127.0.0.1 port: run one experiment at a time. Older SeaweedFS releases and")
    print("branches are built with scripts/build_prefix_stores.sh (see its usage text) and appear as seaweedfs-<label>.")
    return 0


def cmd_run(args: list[str]) -> int:
    if not args or args[0] in ("-h", "--help"):
        print(HELP["run"])
        return 0 if args else 2
    name, rest = args[0].replace("-", "_"), args[1:]
    names = [r["name"] for r in experiments()]
    if name not in names:
        close = difflib.get_close_matches(name, names, n=3, cutoff=0.5)
        hint = f" Did you mean: {', '.join(close)}?" if close else ""
        _err(f"unknown experiment '{args[0]}'.{hint} See: {PROG} list")
        return 2
    return forward(f"tiebreak.experiments.{name}", f"{PROG} run {name}", rest)


def _smoke_verdict(since: float) -> tuple[int, str] | None:
    """Read the result file the smoke run just wrote; None if there is none."""
    import json

    files = [p for p in glob.glob(os.path.join(_results_dir(), "checker_validation", "*.json"))
             if os.path.getmtime(p) >= since - 1]
    if not files:
        return None
    with open(max(files, key=os.path.getmtime)) as f:
        d = json.load(f)
    bf = d.get("brute_force") or {}
    checks = sum(v.get("histories", 0) for v in bf.values())  # each history is judged once per model
    disagree = sum(v.get("disagreements", 0) for v in bf.values())
    toy = d.get("toy_controls") or {}

    def flagged(mode: str) -> tuple[int, int]:
        r = toy.get(mode) or {}
        n = r.get("flagged_lenient", r.get("flagged_strict", 0))  # lenient: a wrong status code alone is no violation
        return n, r.get("rounds", 0)

    (c, cn), (r, rn) = flagged("correct"), flagged("racy")
    ok = bool(bf) and disagree == 0 and cn > 0 and c == 0 and r > 0
    text = (f"checker disagrees with the brute-force reference in {disagree} of {checks} checks; "
            f"correct toy flagged {c}/{cn} rounds; racy toy flagged {r}/{rn}")
    return (0 if ok else 1), text


def cmd_smoke(args: list[str]) -> int:
    if _wants_help(args):
        print(HELP["smoke"])
        return 0
    keep = "--keep" in args
    rest = [a for a in args if a != "--keep"]
    if not keep:
        if "tiebreak.core.paths" in sys.modules:  # would ignore the variable; cannot happen via main()
            _err("internal error: results folder already fixed; re-run as a new process")
            return 2
        os.environ["TIEBREAK_RESULTS_DIR"] = tempfile.mkdtemp(prefix="tiebreak-smoke-")
    print(bold("smoke run: the checker against a brute-force reference, then the toy servers (no store needed)"))
    print(f"results folder: {_results_dir()}" + ("" if keep else "  (temporary; --keep writes to results/)"))
    t0 = time.time()
    code = forward("tiebreak.experiments.checker_validation", f"{PROG} smoke",
                   ["--histories", "2000", "--rounds", "5", *rest])
    if code != 0:
        _err(f"smoke: checker_validation exited with code {code}")
        return code
    verdict = _smoke_verdict(t0)
    if verdict is None:
        _err("smoke: no result file was written, so nothing could be checked")
        return 2
    vcode, text = verdict
    line = f"smoke: {'passed' if vcode == 0 else 'FAILED'} in {time.time() - t0:.0f} s: {text}"
    print(green(line) if vcode == 0 else red(line))
    return vcode


def cmd_validate(args: list[str]) -> int:
    if _wants_help(args):
        print(HELP["validate"])
        return 0
    print(bold("full checker validation (no store needed); results go to " +
               os.path.join(_results_dir(), "checker_validation")))
    return forward("tiebreak.experiments.checker_validation", f"{PROG} validate", args)


def cmd_recheck(args: list[str]) -> int:
    if not args or _wants_help(args):
        print(HELP["recheck"])
        return 0 if args else 2
    return forward("tiebreak.experiments.recheck", f"{PROG} recheck", args)


def cmd_demo(args: list[str]) -> int:
    return forward("tiebreak.demo", f"{PROG} demo", args)


COMMANDS = {"smoke": cmd_smoke, "demo": cmd_demo, "list": cmd_list, "stores": cmd_stores, "run": cmd_run,
            "recheck": cmd_recheck, "validate": cmd_validate}


def dispatch(argv: list[str]) -> int:
    if not argv or argv[0] in ("-h", "--help", "help"):
        print(OVERVIEW)
        return 0
    cmd, rest = argv[0], argv[1:]
    if cmd not in COMMANDS:
        close = difflib.get_close_matches(cmd, list(COMMANDS), n=2, cutoff=0.5)
        hint = f" Did you mean: {', '.join(close)}?" if close else ""
        _err(f"unknown command '{cmd}'.{hint} See: {PROG} --help")
        return 2
    return COMMANDS[cmd](rest)


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    try:
        return dispatch(argv)
    except KeyboardInterrupt:
        print(file=sys.stderr)
        print(f"interrupted. Partial results, if any, are in {_results_dir()}", file=sys.stderr)
        return 130
    except Exception as exc:  # noqa: BLE001  (one readable line instead of a traceback)
        if os.environ.get("TIEBREAK_TRACEBACK", "") not in ("", "0"):
            raise
        msg = (str(exc).strip().splitlines() or [""])[0]
        _err(f"error: {type(exc).__name__}" + (f": {msg}" if msg else ""))
        print("re-run with TIEBREAK_TRACEBACK=1 for the full traceback", file=sys.stderr)
        return 3


if __name__ == "__main__":
    raise SystemExit(main())
