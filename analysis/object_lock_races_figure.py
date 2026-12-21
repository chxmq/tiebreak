"""Plot the Object Lock sweep rates and additional trial rates by platform and lock kind.

    python3 analysis/object_lock_races_figure.py [--platform {arm,x86,baremetal}]

The default uses all three frozen sweeps and the ARM and bare-metal trials. Fixed-size
markers show sweep estimates with Wilson intervals. Small tick marks show additional
trial estimates, which used a different schedule and are kept separate from the sweeps.
"""

from __future__ import annotations

import argparse
import json
import os

import make_figures as mf
import manifest
from make_figures import AQUA, BLUE, ORANGE, plt

KINDS = (("hold", "Legal hold"), ("retention", "Retention"), ("governance", "Retention upgrade"))
SERIES = (
    ("ceph-v21.2.1", "Ceph RGW v21.2.1", BLUE, "o"),
    ("versity-1.12.0", "Versity 1.12.0", ORANGE, "s"),
    ("seaweedfs-4.59", "SeaweedFS 4.59", AQUA, "^"),
    ("minio", "MinIO", "#8a5bc7", "D"),
    ("rustfs", "RustFS 1.0.5", "#a8872a", "v"),
)


def frozen_inputs(hosts):
    for host in hosts:
        prefix = f"object_lock_races_{host}"
        yield (host, [manifest.data(f"{prefix}_sweep")],
               [manifest.data(k) for k in manifest.SPEC if k.startswith(f"{prefix}_trial")])


def explicit_inputs(paths):
    grouped = {}
    for path in paths:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        hosts = {manifest.platform_id(row["platform"]) for row in data.values()
                 if isinstance(row, dict) and "protect" in row}
        if len(hosts) != 1 or None in hosts:
            raise SystemExit(f"expected one recognized measurement platform in {path}")
        host, = hosts
        grouped.setdefault(host, []).append(data)
    return [(host, runs, []) for host, runs in grouped.items()]


def counts(runs, store, kind):
    cells = [run[store]["protect"][kind]["summary"] for run in runs
             if store in run and kind in run[store]["protect"]]
    return sum(c["lock_ok_version_gone"] for c in cells), sum(c["rounds"] for c in cells)


def fig_object_lock_races(inputs, name="object_lock_races"):
    fig, axes = plt.subplots(len(inputs), 1, figsize=(mf.COLW, 1.1 * len(inputs) + 0.85),
                             squeeze=False, sharex=True)
    handles = {}
    for ax, (host, sweeps, trials) in zip(axes[:, 0], inputs):
        for i, (store, label, colour, marker) in enumerate(SERIES):
            for j, (kind, _) in enumerate(KINDS):
                k, n = counts(sweeps, store, kind)
                if not n:
                    continue
                x = j + (i - (len(SERIES) - 1) / 2) * 0.15
                for trial in trials:
                    trial_k, trial_n = counts([trial], store, kind)
                    if trial_n:
                        ax.plot(x, trial_k / trial_n, color=colour, marker="_", ms=5, alpha=0.6)
                p = k / n
                lo, hi = mf.wilson(k, n)
                handles[label] = ax.errorbar(
                    x, p, yerr=[[max(0, p - lo)], [max(0, hi - p)]], color=colour,
                    marker=marker, ms=3.8, elinewidth=0.8, mfc="white", zorder=3,
                )
        ax.text(0.02, 0.98, manifest.PLATFORM_LABELS[host], va="top", transform=ax.transAxes)
        mf._percent_axis(ax)
        ax.set_yticks([0, 0.5, 1], ["0%", "50%", "100%"])
        ax.tick_params(axis="x", length=2)
    if not handles:
        raise SystemExit("no sweep rounds found for the figure's store builds")
    axes[-1, 0].set_xticks(range(len(KINDS)), [label for _, label in KINDS])
    axes[-1, 0].set_xlim(-0.5, len(KINDS) - 0.5)
    axes[0, 0].legend(handles.values(), handles.keys(), frameon=False, loc="lower left",
                      bbox_to_anchor=(0, 1), ncol=2, borderaxespad=0.15,
                      handletextpad=0.35, columnspacing=0.8)
    fig.tight_layout(pad=0.4, h_pad=0.35)
    mf._save(fig, name)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--platform", choices=manifest.PLATFORMS, help="plot just one frozen platform")
    parser.add_argument("paths", nargs="*", help="plot only these explicitly named sweep files")
    args = parser.parse_args()
    if args.platform and args.paths:
        parser.error("--platform cannot be combined with explicit paths")
    hosts = (args.platform,) if args.platform else tuple(manifest.PLATFORMS)
    inputs = explicit_inputs(args.paths) if args.paths else list(frozen_inputs(hosts))
    name = f"object_lock_races_{args.platform}" if args.platform else "object_lock_races"
    os.makedirs(mf.OUT, exist_ok=True)
    fig_object_lock_races(inputs, name)
    print("figure written to", mf.OUT)
