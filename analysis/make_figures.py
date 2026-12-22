"""Build the data figures from the result files named in results/manifest.json.

    python3 analysis/make_figures.py

Writes PDF figures to figures/ (or $TIEBREAK_FIGURES_DIR). No number is typed in by hand, and no file is chosen by "newest":
see analysis/manifest.py. Colours are validated categorical slots (blue, orange, aqua). The series also differ
in marker shape, marker fill and line style, so the figures read in grayscale print.

Figures are drawn at the width of one column of a two-column page, so they need no scaling and all text is 8 pt
(the template asks for 8 to 10 pt; captions are 7 pt).
"""

from __future__ import annotations

import math
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import manifest  # noqa: E402

OUT = os.environ.get("TIEBREAK_FIGURES_DIR") or os.path.join(manifest.ROOT, "figures")
BLUE, ORANGE, AQUA = "#2a78d6", "#eb6834", "#1baf7a"
INK, MUTED, GRID = "#1f1f1e", "#55544f", "#e4e3df"
COLW = 85.29 / 25.4  # one column of a two-column page, in inches

plt.rcParams.update({
    "font.family": "serif", "font.serif": ["Times New Roman", "Times", "DejaVu Serif"], "font.size": 8,
    "legend.fontsize": 8,
    "axes.edgecolor": MUTED, "axes.labelcolor": INK, "xtick.color": INK, "ytick.color": INK,
    "axes.spines.top": False, "axes.spines.right": False, "axes.linewidth": 0.6, "pdf.fonttype": 42,
})


def wilson(k: int, n: int, z: float = 1.96) -> tuple[float, float]:
    if n == 0:
        return 0.0, 1.0
    p = k / n
    d = 1 + z * z / n
    c = (p + z * z / (2 * n)) / d
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return max(0.0, c - h), min(1.0, c + h)


def rounds_of(d: dict, absolute: bool) -> list[tuple[float, int]]:
    """Every evaluated round of a timing-window file as (measured gap in ms, 1 if violation)."""
    if d.get("run", {}).get("schema", 0) < 3:
        raise SystemExit(f"refusing a timing file without measured gaps (old schema): {d.get('store')}")
    return [(abs(r["gap"]) if absolute else r["gap"], r["v"]) for r in d["per_round"]
            if r["v"] is not None and r["gap"] is not None]


def binned(rounds: list[tuple[float, int]], edges: list[float], min_n: int = 8) -> list[tuple[float, int, int]]:
    """(mean measured gap, violations, rounds) per bin [edges[i], edges[i+1]); bins with few rounds are dropped."""
    out = []
    for lo, hi in zip(edges, edges[1:]):
        sel = [(g, b) for g, b in rounds if lo <= g < hi]
        if len(sel) >= min_n:
            out.append((sum(g for g, _ in sel) / len(sel), sum(b for _, b in sel), len(sel)))
    return out


def _plot_bins(ax, bins, colour, marker, label, hollow=False, ls="-"):
    xs = [b[0] for b in bins]
    ps = [b[1] / b[2] for b in bins]
    lo = [max(0.0, p - wilson(b[1], b[2])[0]) for p, b in zip(ps, bins)]  # max: rounding can give -1e-17
    hi = [max(0.0, wilson(b[1], b[2])[1] - p) for p, b in zip(ps, bins)]
    ax.errorbar(xs, ps, yerr=[lo, hi], color=colour, marker=marker, ms=3.8, lw=1.1, ls=ls, elinewidth=0.7, capsize=0,
                mfc="white" if hollow else colour, mec=colour if hollow else "white", mew=0.9 if hollow else 0.5,
                label=label, zorder=3)


def _percent_axis(ax):
    ax.set_ylim(-0.04, 1.06)
    ax.set_yticks([0, 0.25, 0.5, 0.75, 1])
    ax.set_yticklabels(["0%", "25%", "50%", "75%", "100%"])
    ax.grid(axis="y", color=GRID, lw=0.5, zorder=0)


def fig_window() -> None:
    """Violation rate against the client-side send gap, on a millisecond scale."""
    fig, (a, b) = plt.subplots(2, 1, figsize=(COLW, 4.25))
    step = 0.25
    # (a) two conditional deletes of the same version: only |gap| matters
    edges = [i * step for i in range(int(3 / step) + 1)]
    series = [("window_seaweedfs_arm", "4.53, ARM VM", BLUE, "o", False, "-"),
              ("window_seaweedfs_x86", "4.53, x86 VM", ORANGE, "s", True, (0, (4, 1.5))),
              ("window_seaweedfs_baremetal", "4.53, bare metal", AQUA, "D", True, "-."),
              ("window_seaweedfs_fix_arm", "PR head, ARM VM", MUTED, "^", False, ":")]
    for key, label, colour, marker, hollow, ls in series:
        try:
            d = manifest.data(key)
        except (KeyError, FileNotFoundError):
            continue
        _plot_bins(a, binned(rounds_of(d, True), edges), colour, marker, label, hollow, ls)
        if key == "window_seaweedfs_arm":
            lat = d["baseline_latency_ms"]["conditional_delete"]["median"]
            a.axvline(lat, color=MUTED, lw=0.7, ls=(0, (3, 2)), zorder=1)
            a.text(lat - 0.04, 0.56, "median\nlatency", color=MUTED, va="top", ha="right", linespacing=0.95)
    _percent_axis(a)
    a.set_xlim(-0.1, 3.0)
    a.set_xlabel("Client-side send gap between deletes (ms)\n(a)")
    a.set_ylabel("Rounds with\ntwo successes")
    a.legend(frameon=False, loc="lower left", bbox_to_anchor=(0, 1), ncol=2, handlelength=1.8,
             borderaxespad=0.15, labelspacing=0.25, columnspacing=0.75, handletextpad=0.45)
    # (b) upload against delete: the sign of the gap matters
    edges = [-8 + i * 0.5 for i in range(33)]  # this window is several ms wide: 0.5 ms bins from -8 to +8
    for key, label, colour, marker, hollow, ls in [
        ("window_versity_arm", "ARM VM", BLUE, "o", False, "-"),
        ("window_versity_x86", "x86 VM", ORANGE, "s", True, (0, (4, 1.5))),
        ("window_versity_baremetal", "Bare metal", AQUA, "D", True, "-."),
    ]:
        try:
            d = manifest.data(key)
        except (KeyError, FileNotFoundError):
            continue
        _plot_bins(b, binned(rounds_of(d, False), edges), colour, marker, label, hollow, ls)
        if key == "window_versity_arm":
            lat = d["baseline_latency_ms"]["put"]["median"]
            b.axvline(lat, color=MUTED, lw=0.7, ls=(0, (3, 2)), zorder=1)
            b.text(lat + 0.1, 1.0, "median\nlatency", color=MUTED, va="top", linespacing=0.95)
    _percent_axis(b)
    b.set_xlim(-3.2, 3.2)
    b.axvline(0, color=GRID, lw=0.6, zorder=0)
    b.set_xlabel("Client-side send gap (ms), negative if delete sent first\n(b)")
    b.set_ylabel("Version readback\nviolations")
    b.legend(frameon=False, loc="upper left", handlelength=2.2, borderaxespad=0.1, labelspacing=0.25)
    fig.tight_layout(pad=0.3, h_pad=0.6)
    _save(fig, "vulnerability_window")


def fig_replication() -> None:
    """Per-trial rates (small marks), the pooled rate and its 95% interval over trials, by platform."""
    # row label: defect ID, build, number of clients; "control" = a build without the defect
    rows = [("N1: SeaweedFS 4.53\n2 clients", "rep_n1", 2),
            ("N1: SeaweedFS 4.53\n8 clients", "rep_n1", 8),
            ("N1 control: fix branch\n2 clients", "rep_n1_fix", 2),
            ("N1 control: fix branch\n8 clients", "rep_n1_fix", 8),
            ("K7: Versity 1.11.0\n2 requests", "rep_lost_versity", 2),
            ("K1: SeaweedFS 4.51\n4 clients", "rep_k1", 4),
            ("K1 control: SeaweedFS 4.53\n4 clients", "rep_k1_control", 4)]
    platforms = [("arm", "ARM VM", BLUE, "o", -0.23, False),
                 ("x86", "x86 VM", ORANGE, "s", 0.0, True),
                 ("baremetal", "Bare metal", AQUA, "D", 0.23, True)]
    fig, ax = plt.subplots(figsize=(COLW, 2.6))
    for i, (label, key, writers) in enumerate(rows):
        for suffix, plabel, colour, marker, dy, hollow in platforms:
            try:
                d = manifest.data(f"{key}_{suffix}")
            except (KeyError, FileNotFoundError):
                continue
            cell = next((c for c in d["cells"] if c["writers"] == writers), None)
            if cell is None:
                continue
            if not cell.get("ci95"):
                continue
            rates = [e / n for e, n in zip(cell["per_trial"], cell["per_trial_evaluated"]) if n]
            mean, (lo, hi) = cell["pooled_rate"], cell["ci95"]  # interval as chosen in replication.trial_stats
            ax.plot(rates, [i + dy] * len(rates), ls="none", marker="|",
                    ms=5, mew=0.8, color=colour, alpha=0.55, zorder=2)
            interval = None if key == "rep_k1" else [[mean - lo], [hi - mean]]
            ax.errorbar([mean], [i + dy], xerr=interval, color=colour, marker=marker, ms=4.2,
                        elinewidth=1.0, capsize=0, mfc="white" if hollow else colour,
                        mec=colour if hollow else "white", mew=0.9 if hollow else 0.6, ls="none", zorder=3,
                        label=plabel if i == 0 else None)
    ax.set_yticks(range(len(rows)))
    ax.set_yticklabels([r[0] for r in rows], linespacing=0.95)
    ax.invert_yaxis()
    ax.set_xlim(-0.03, 1.03)
    ax.set_xticks([0, 0.25, 0.5, 0.75, 1])
    ax.set_xticklabels(["0%", "25%", "50%", "75%", "100%"])
    ax.grid(axis="x", color=GRID, lw=0.5, zorder=0)
    ax.set_xlabel("Rounds with a violation")
    handles, labels = ax.get_legend_handles_labels()
    fig.legend(handles, labels, frameon=False, loc="upper center", ncol=3,
               handlelength=1.5, handletextpad=0.4, columnspacing=0.8)
    fig.tight_layout(rect=(0, 0, 1, 0.91), pad=0.3)
    _save(fig, "replication")


def _save(fig, name: str) -> None:
    fig.savefig(os.path.join(OUT, f"{name}.pdf"))
    if os.environ.get("PREVIEW_DIR"):
        fig.savefig(os.path.join(os.environ["PREVIEW_DIR"], f"{name}.png"), dpi=250)
    plt.close(fig)


if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    fig_window()
    fig_replication()
    print("figures written to", OUT)
