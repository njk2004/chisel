#!/usr/bin/env python3
"""
Figures for the paper, from the result JSONs (one file per repeat).

  python eval/paper_figures.py \\
      --results  eval/results/paper/rep*/eval_results_real.json \\
      --ablation eval/results/paper/rep1/ablation_*.json \\
      --out      paper/ieee/figs

Writes fig_main.png, fig_timeline.png and fig_ablation.png (+ .pdf).
Print-oriented: one measure per panel (no dual axes), CHISEL highlighted
against neutral bars, line identity carried by color AND dash pattern so the
figures survive grayscale printing.
"""
import argparse
import json
import os
import statistics
from collections import OrderedDict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

MB = 1e6
INK, INK2, GRID = "#0b0b0b", "#52514e", "#e4e3df"
HIGHLIGHT, NEUTRAL, ORACLE = "#2a78d6", "#b9b8b1", "#7f7e78"
# Reference categorical slots 1-4, fixed order (identity follows the method).
LINES = OrderedDict([
    ("ingest_order", ("Ingest-Order", "#eb6834", (0, (5, 2)))),
    ("static_zorder", ("Static-Sort", "#1baf7a", (0, (1, 1.5)))),
    ("pixels_style", ("Compact+Cache", "#eda100", (0, (6, 2, 1, 2)))),
    ("chisel", ("CHISEL", "#2a78d6", "solid")),
])
NAMES = {
    "ingest_order": "Ingest-\nOrder", "static_compaction": "Static-\nCompact.",
    "static_zorder": "Static-\nSort", "static_zorder_alt": "Static-\nSort-Alt",
    "pixels_style": "Compact\n+Cache", "chisel": "CHISEL", "static_oracle": "Static-\nOracle",
    "delta_zorder": "Delta-\nZOrder",
}
ABL = {
    "chisel": "Full", "chisel_no_cache": "No\ncache", "chisel_no_sort": "No\nsort",
    "chisel_profiler_only": "Profiler\nonly", "chisel_no_budget": "No\nbudget",
    "chisel_no_adaptation": "No\nadapt.", "chisel_no_decay": "No\ndecay",
    "chisel_no_amortization": "No\namort.", "chisel_no_file_skipping": "No file\nskip.",
}

plt.rcParams.update({
    "font.family": "serif", "font.size": 8, "axes.titlesize": 8.5,
    "axes.edgecolor": INK2, "axes.labelcolor": INK, "xtick.color": INK2, "ytick.color": INK2,
    "axes.spines.top": False, "axes.spines.right": False, "axes.linewidth": 0.6,
    "xtick.major.width": 0.6, "ytick.major.width": 0.6, "legend.frameon": False,
})


def load(paths):
    runs = []
    for p in paths:
        with open(p) as f:
            data = json.load(f)
        if isinstance(data, list) and data and isinstance(data[0], dict) and "baseline" in data[0]:
            runs.append([r for r in data if not r.get("is_sweep")])
    return runs


def by_method(runs, keep_ablation=False):
    out = OrderedDict()
    for run in runs:
        for r in run:
            if r.get("is_ablation") and not keep_ablation:
                continue
            out.setdefault(r["baseline"], []).append(r)
    return out


def mean_sd(vals):
    vals = [v for v in vals if v is not None]
    if not vals:
        return 0.0, 0.0
    return statistics.mean(vals), (statistics.stdev(vals) if len(vals) > 1 else 0.0)


def _grid(ax, axis="y"):
    ax.grid(axis=axis, color=GRID, linewidth=0.5)
    ax.set_axisbelow(True)


def _bars(ax, labels, means, sds, colors, fmt, log=False):
    x = range(len(labels))
    ax.bar(x, means, yerr=sds if any(sds) else None, width=0.62, color=colors,
           edgecolor="white", linewidth=1.0, error_kw={"elinewidth": 0.7, "capsize": 2, "ecolor": INK2})
    ax.set_xticks(list(x))
    ax.set_xticklabels(labels, fontsize=6.6)
    if log:
        ax.set_yscale("log")
    for i, m in enumerate(means):
        ax.annotate(fmt(m), (i, m), xytext=(0, 2), textcoords="offset points",
                    ha="center", va="bottom", fontsize=6.2, color=INK)
    _grid(ax)


def fig_main(runs, out):
    g = by_method(runs)
    # Static-Sort-Alt mirrors Static-Sort; it stays in the table, not the figure.
    order = [m for m in ("ingest_order", "static_compaction", "static_zorder",
                         "pixels_style", "delta_zorder", "chisel", "static_oracle") if m in g]
    colors = [HIGHLIGHT if m == "chisel" else (ORACLE if m == "static_oracle" else NEUTRAL) for m in order]
    labels = [NAMES[m] for m in order]
    lat = [mean_sd([r["latency_mean_ms"] for r in g[m]]) for m in order]
    sto = [mean_sd([(r.get("storage_bytes_mean") or 0) / MB for r in g[m]]) for m in order]
    fig, axes = plt.subplots(1, 2, figsize=(7.16, 2.35))
    _bars(axes[0], labels, [a for a, _ in lat], [b for _, b in lat], colors, lambda v: f"{v:,.0f}")
    axes[0].set_title("(a) Mean query latency (ms)", loc="left")
    _bars(axes[1], labels, [a for a, _ in sto], [b for _, b in sto], colors,
          lambda v: f"{v:.2f}" if v < 10 else f"{v:.0f}", log=True)
    axes[1].set_title("(b) Storage read per query (MB, log scale)", loc="left")
    fig.tight_layout(w_pad=2.0)
    _save(fig, out, "fig_main")


def _rolling_median(vals, k=9):
    h = k // 2
    return [statistics.median(vals[max(0, i - h): i + h + 1]) for i in range(len(vals))]


def fig_timeline(runs, out):
    run = {r["baseline"]: r for r in runs[0]}
    fig, axes = plt.subplots(2, 1, figsize=(3.5, 3.8), sharex=True)
    for m, (label, color, dash) in LINES.items():
        if m not in run:
            continue
        pq = run[m]["per_query_detail"]
        x = [q["query_index"] for q in pq]
        sto = [max((q.get("storage_bytes_read") or 0) / MB, 0.01) for q in pq]
        lat = _rolling_median([q["latency_ms"] / 1000 for q in pq])
        lw = 1.4 if m == "chisel" else 1.0
        axes[0].plot(x, sto, color=color, linestyle=dash, linewidth=lw, label=label)
        axes[1].plot(x, lat, color=color, linestyle=dash, linewidth=lw, label=label)
    phases = []
    pq = run["chisel"]["per_query_detail"]
    for a, b in zip(pq, pq[1:]):
        if a["phase"] != b["phase"]:
            phases.append(b["query_index"])
    reorgs = [e["query_index"] for e in run["chisel"].get("reorg_events", []) if e.get("status") != "failed"]
    for ax in axes:
        for p in phases:
            ax.axvline(p, color=INK2, linewidth=0.7, linestyle="--")
        for r in reorgs:
            ax.axvline(r, color=HIGHLIGHT, linewidth=0.6, linestyle=":")
        _grid(ax, "both")
    axes[0].set_yscale("log")
    axes[0].set_ylim(0.008, 400)
    axes[0].set_ylabel("Storage read (MB)")
    axes[0].set_title("(a) Bytes read from storage per query", loc="left")
    axes[1].set_ylabel("Latency (s)")
    axes[1].set_title("(b) Query latency, 9-query rolling median", loc="left")
    axes[1].set_xlabel("Query index")
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, ncol=4, fontsize=6.0, loc="upper center",
               bbox_to_anchor=(0.5, 1.0), handlelength=2.2, columnspacing=0.8)
    axes[0].annotate("cache hit = 0 MB", (375, 0.01), xytext=(0, 3), textcoords="offset points",
                     ha="right", fontsize=6, color=INK2)
    fig.tight_layout(h_pad=0.6, rect=(0, 0, 1, 0.95))
    _save(fig, out, "fig_timeline")


def fig_ablation(abl_runs, out):
    g = by_method(abl_runs, keep_ablation=True)
    order = [m for m in ABL if m in g]
    labels = [ABL[m] for m in order]
    colors = [HIGHLIGHT if m == "chisel" else NEUTRAL for m in order]
    sto = [mean_sd([(r.get("storage_bytes_mean") or 0) / MB for r in g[m]]) for m in order]
    lat = [mean_sd([r["latency_mean_ms"] for r in g[m]]) for m in order]
    fig, axes = plt.subplots(1, 2, figsize=(7.16, 2.3))
    _bars(axes[0], labels, [a for a, _ in sto], [b for _, b in sto], colors,
          lambda v: f"{v:.1f}", log=True)
    axes[0].set_title("(a) Storage read per query (MB, log scale)", loc="left")
    _bars(axes[1], labels, [a for a, _ in lat], [b for _, b in lat], colors, lambda v: f"{v:,.0f}")
    axes[1].set_title("(b) Mean query latency (ms)", loc="left")
    fig.tight_layout(w_pad=2.0)
    _save(fig, out, "fig_ablation")


def fig_scalability(paths, out, compact=False):
    """Storage read and mean latency against dataset size, one line per method.
    `paths` are result files of the scalability runs plus the full-size run.
    compact=True draws a single-column version (fig_scalability_col)."""
    points = {}
    for p in paths:
        with open(p) as f:
            data = json.load(f)
        meta_path = p.replace(".json", "_run_metadata.json")
        with open(meta_path) as f:
            size_gb = json.load(f)["original_dataset_bytes"] / 1e9
        for r in data:
            if r["baseline"] in LINES and not r.get("is_sweep") and not r.get("is_ablation"):
                points.setdefault(r["baseline"], []).append(
                    (size_gb, (r.get("storage_bytes_total") or 0) / 1e9, r["latency_mean_ms"]))
    fig, axes = plt.subplots(1, 2, figsize=(3.5, 2.05) if compact else (7.16, 2.3))
    for m, (label, color, dash) in LINES.items():
        if m not in points:
            continue
        pts = sorted(points[m])
        x = [p[0] for p in pts]
        lw = 1.6 if m == "chisel" else 1.1
        axes[0].plot(x, [p[1] for p in pts], color=color, linestyle=dash, linewidth=lw,
                     marker="o", markersize=3.5, label=label)
        axes[1].plot(x, [p[2] for p in pts], color=color, linestyle=dash, linewidth=lw,
                     marker="o", markersize=3.5, label=label)
    axes[0].set_yscale("log")
    if compact:
        axes[0].set_title("(a) Storage read (GB, log)", loc="left", fontsize=7.5)
        axes[1].set_title("(b) Mean latency (ms)", loc="left", fontsize=7.5)
    else:
        axes[0].set_title("(a) Total storage read, 375 queries (GB, log scale)", loc="left")
        axes[1].set_title("(b) Mean query latency (ms)", loc="left")
    for ax in axes:
        ax.set_xlabel("Dataset size (GB)", fontsize=7 if compact else 8)
        if compact:
            ax.tick_params(labelsize=6.5)
        _grid(ax, "both")
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, ncol=4 if not compact else 2, fontsize=6.0 if compact else 6.5,
               loc="upper center", bbox_to_anchor=(0.5, 1.0), handlelength=2.2, columnspacing=0.8)
    fig.tight_layout(w_pad=1.2 if compact else 2.0, rect=(0, 0, 1, 0.84 if compact else 0.9))
    _save(fig, out, "fig_scalability_col" if compact else "fig_scalability")


def _save(fig, out, name):
    os.makedirs(out, exist_ok=True)
    fig.savefig(os.path.join(out, f"{name}.png"), dpi=300)
    fig.savefig(os.path.join(out, f"{name}.pdf"))
    plt.close(fig)
    print(f"wrote {name}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", nargs="*", default=[])
    ap.add_argument("--ablation", nargs="*", default=[])
    ap.add_argument("--scalability", nargs="*", default=[],
                    help="result files of the dataset-size sweep (e.g. scalability/n*/eval_results_real.json "
                         "plus rep1/eval_results_real.json for the full size)")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    if args.scalability:
        fig_scalability(args.scalability, args.out)
        fig_scalability(args.scalability, args.out, compact=True)
    runs = load(args.results)
    if runs:
        fig_main(runs, args.out)
        fig_timeline(runs, args.out)
    abl = load(args.ablation)
    if abl:
        fig_ablation(abl, args.out)


if __name__ == "__main__":
    main()
