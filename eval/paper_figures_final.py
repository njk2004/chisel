#!/usr/bin/env python3
"""
Final figures for the 6-page paper (fig_overview, fig_timeline2,
fig_scalability2), drawn from the saved result files.

  python eval/paper_figures_final.py --results-dir eval/results/paper --out paper/ieee6/figs

fig_overview: both workloads side by side, storage read per query and median
latency, one shared row of method labels. Values are the same as in the
tables: means over the two shift runs where two exist, single runs otherwise.
"""
import argparse
import json
import os
import statistics

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Patch

MB = 1e6
INK, INK2, GRID = "#0b0b0b", "#52514e", "#e4e3df"
HIGHLIGHT, NEUTRAL = "#2a78d6", "#c4c3bc"
BAND = "#f3f2ee"
LINE_STYLES = [  # (key, label, color, dash, width)
    ("ingest_order", "Ingest-Order", "#eb6834", (0, (5, 2)), 1.0),
    ("static_zorder", "Static-Sort", "#1baf7a", (0, (1, 1.5)), 1.0),
    ("pixels_style", "Compact+Cache", "#eda100", (0, (6, 2, 1, 2)), 1.0),
    ("chisel", "CHISEL", "#2a78d6", "solid", 1.5),
]

plt.rcParams.update({
    "font.family": "serif", "font.size": 7.5, "axes.titlesize": 8,
    "axes.edgecolor": INK2, "axes.labelcolor": INK, "xtick.color": INK2, "ytick.color": INK,
    "axes.spines.top": False, "axes.spines.right": False, "axes.linewidth": 0.6,
    "xtick.major.width": 0.6, "ytick.major.width": 0, "legend.frameon": False,
})


def _load(path):
    with open(path) as f:
        return {r["baseline"]: r for r in json.load(f) if not r.get("is_sweep")}


def _save(fig, out, name):
    os.makedirs(out, exist_ok=True)
    fig.savefig(os.path.join(out, f"{name}.png"), dpi=300)
    fig.savefig(os.path.join(out, f"{name}.pdf"))
    plt.close(fig)
    print(f"wrote {name}")


# ---------------------------------------------------------------------------

def fig_overview(d, out):
    rep1 = _load(f"{d}/rep1/eval_results_real.json")
    rep2 = _load(f"{d}/rep2/eval_results_real.json")
    dshift = _load(f"{d}/rep1/delta_zorder.json")["delta_zorder"]
    agg = _load(f"{d}/workload_agg/eval_results_real.json")
    dagg = _load(f"{d}/workload_agg/delta_zorder.json")["delta_zorder"]
    c8 = _load(f"{d}/workload_agg/agg_cache8g.json")["pixels_style"]

    def m2(key, field, scale=1.0):
        return statistics.mean([rep1[key][field], rep2[key][field]]) / scale

    rows = ["Ingest-Order", "Static-Sort", "Compact+Cache (1 GiB)", "Compact+Cache (8 GiB)",
            "Delta-ZOrder", "CHISEL"]
    shift_sto = [m2("ingest_order", "storage_bytes_mean", MB), m2("static_zorder", "storage_bytes_mean", MB),
                 m2("pixels_style", "storage_bytes_mean", MB), None,
                 dshift["storage_bytes_mean"] / MB, m2("chisel", "storage_bytes_mean", MB)]
    shift_p50 = [m2("ingest_order", "latency_p50_ms"), m2("static_zorder", "latency_p50_ms"),
                 m2("pixels_style", "latency_p50_ms"), None,
                 dshift["latency_p50_ms"], m2("chisel", "latency_p50_ms")]
    agg_sto = [agg["ingest_order"]["storage_bytes_mean"] / MB, agg["static_zorder"]["storage_bytes_mean"] / MB,
               agg["pixels_style"]["storage_bytes_mean"] / MB, c8["storage_bytes_mean"] / MB,
               dagg["storage_bytes_mean"] / MB, agg["chisel"]["storage_bytes_mean"] / MB]
    agg_p50 = [agg["ingest_order"]["latency_p50_ms"], agg["static_zorder"]["latency_p50_ms"],
               agg["pixels_style"]["latency_p50_ms"], c8["latency_p50_ms"],
               dagg["latency_p50_ms"], agg["chisel"]["latency_p50_ms"]]

    panels = [
        ("(a) Shift: MB read per query", shift_sto, "MB", False, lambda v: f"{v:.2f}" if v < 10 else f"{v:.0f}"),
        ("(b) Shift: median latency", shift_p50, "ms", False, lambda v: f"{v:,.0f}"),
        ("(c) Agg: MB read per query", agg_sto, "MB", False, lambda v: f"{v:.1f}" if v < 100 else f"{v:.0f}"),
        ("(d) Agg: median latency", agg_p50, "ms", False, lambda v: f"{v:,.0f}"),
    ]
    fig, axes = plt.subplots(1, 4, figsize=(7.16, 1.85), sharey=True)
    y = list(range(len(rows)))[::-1]
    for ax, (title, vals, unit, log, fmt) in zip(axes, panels):
        for yi, name, v in zip(y, rows, vals):
            color = HIGHLIGHT if name == "CHISEL" else NEUTRAL
            if v is None:
                ax.text(0.02, yi, "n/a", transform=ax.get_yaxis_transform(), va="center",
                        fontsize=6.5, color=INK2, style="italic")
                continue
            ax.barh(yi, v, height=0.64, color=color, edgecolor="white", linewidth=0.8)
        if log:
            ax.set_xscale("log")
        vmax = max(v for v in vals if v is not None)
        vmin = min(v for v in vals if v is not None)
        ax.set_xlim((vmin / 3 if log else 0), vmax * (6 if log else 1.38))
        for yi, name, v in zip(y, rows, vals):
            if v is None:
                continue
            ax.text(v * (1.15 if log else 1.0) + (0 if log else vmax * 0.03), yi, fmt(v),
                    va="center", fontsize=6.6, color=INK,
                    fontweight="bold" if name == "CHISEL" else "normal")
        ax.set_title(title, loc="left", fontsize=7.0)
        ax.set_xlabel(unit, fontsize=6.8, color=INK2)
        ax.tick_params(axis="x", labelsize=6.3)
        ax.grid(axis="x", color=GRID, linewidth=0.5)
        ax.set_axisbelow(True)
        ax.spines["left"].set_visible(False)
    axes[0].set_yticks(y)
    axes[0].set_yticklabels(rows, fontsize=7)
    for lbl in axes[0].get_yticklabels():
        if lbl.get_text() == "CHISEL":
            lbl.set_fontweight("bold")
            lbl.set_color(HIGHLIGHT)
    fig.tight_layout(w_pad=0.6)
    _save(fig, out, "fig_overview")


# ---------------------------------------------------------------------------

def _rolling_median(vals, k=9):
    h = k // 2
    return [statistics.median(vals[max(0, i - h): i + h + 1]) for i in range(len(vals))]


def fig_timeline2(d, out):
    run = _load(f"{d}/rep1/eval_results_real.json")
    pq = run["chisel"]["per_query_detail"]
    bounds, phases = [0], []
    for a, b in zip(pq, pq[1:]):
        if a["phase"] != b["phase"]:
            bounds.append(b["query_index"])
    bounds.append(len(pq))
    cols = []
    for i in range(len(bounds) - 1):
        cols.append(pq[bounds[i]]["filter_column"])
    reorgs = [e["query_index"] for e in run["chisel"]["reorg_events"] if e.get("status") != "failed"]

    fig, axes = plt.subplots(2, 1, figsize=(3.5, 3.4), sharex=True)
    for ax in axes:
        for i in range(len(bounds) - 1):
            if i % 2 == 0:
                ax.axvspan(bounds[i], bounds[i + 1], color=BAND, zorder=0, linewidth=0)
        ax.grid(axis="y", color=GRID, linewidth=0.5)
        ax.set_axisbelow(True)
        ax.set_xlim(0, len(pq))
    for key, label, color, dash, lw in LINE_STYLES:
        q = run[key]["per_query_detail"]
        x = [r["query_index"] for r in q]
        sto = [max((r.get("storage_bytes_read") or 0) / MB, 0.01) for r in q]
        lat = _rolling_median([r["latency_ms"] / 1000 for r in q])
        axes[0].plot(x, sto, color=color, linestyle=dash, linewidth=lw, label=label, zorder=3 if key == "chisel" else 2)
        axes[1].plot(x, lat, color=color, linestyle=dash, linewidth=lw, label=label, zorder=3 if key == "chisel" else 2)
    for r in reorgs:
        for ax in axes:
            ax.axvline(r, color=HIGHLIGHT, linewidth=0.5, alpha=0.6, zorder=1)
        axes[0].plot([r], [400], marker="v", color=HIGHLIGHT, markersize=4, clip_on=False, zorder=4)
    for i, c in enumerate(cols):
        axes[0].text((bounds[i] + bounds[i + 1]) / 2, 700, c, ha="center", va="bottom",
                     fontsize=6.8, color=INK2, style="italic")
    axes[0].set_yscale("log")
    axes[0].set_ylim(0.008, 400)
    axes[0].set_ylabel("Storage read (MB)", fontsize=7)
    axes[0].text(len(pq) - 3, 0.0115, "cache hit = 0 MB", ha="right", fontsize=5.8, color=INK2)
    axes[1].set_ylabel("Latency (s)", fontsize=7)
    axes[1].set_xlabel("Query index", fontsize=7)
    axes[0].set_title("(a) Bytes read from storage per query", loc="left", fontsize=7.6, pad=17)
    axes[1].set_title("(b) Query latency (9-query rolling median)", loc="left", fontsize=7.6)
    handles, labels = axes[0].get_legend_handles_labels()
    handles.append(plt.Line2D([], [], color=HIGHLIGHT, marker="v", linestyle="none", markersize=4))
    labels.append("CHISEL rewrite")
    fig.legend(handles, labels, ncol=3, fontsize=6.2, loc="upper center", bbox_to_anchor=(0.5, 1.0),
               handlelength=2.2, columnspacing=0.9)
    fig.tight_layout(h_pad=0.5, rect=(0, 0, 1, 0.89))
    _save(fig, out, "fig_timeline2")


# ---------------------------------------------------------------------------

def fig_scalability2(d, out):
    files = [f"{d}/scalability/n10/eval_results_real.json", f"{d}/scalability/n30/eval_results_real.json",
             f"{d}/scalability/n60/eval_results_real.json", f"{d}/rep1/eval_results_real.json"]
    pts = {}
    for p in files:
        with open(p.replace(".json", "_run_metadata.json")) as f:
            size = json.load(f)["original_dataset_bytes"] / 1e9
        res = _load(p)
        for key, *_ in LINE_STYLES:
            r = res[key]
            pts.setdefault(key, []).append((size, r["storage_bytes_total"] / 1e9, r["latency_mean_ms"]))
    fig, axes = plt.subplots(1, 2, figsize=(3.5, 2.1))
    for key, label, color, dash, lw in LINE_STYLES:
        p = sorted(pts[key])
        x = [a for a, _, _ in p]
        axes[0].plot(x, [b for _, b, _ in p], color=color, linestyle=dash, linewidth=lw + 0.2,
                     marker="o", markersize=3, label=label)
        axes[1].plot(x, [c for _, _, c in p], color=color, linestyle=dash, linewidth=lw + 0.2,
                     marker="o", markersize=3, label=label)
    axes[0].set_yscale("log")
    ing, ch = sorted(pts["ingest_order"])[-1], sorted(pts["chisel"])[-1]
    # Arrow anchored exactly at Ingest-Order and CHISEL data points so it
    # cannot be visually confused with Static-Sort (~40 GB on the log axis).
    axes[0].annotate("", xy=(ch[0], ch[1]), xytext=(ing[0], ing[1]),
                     arrowprops=dict(arrowstyle="<->", color=HIGHLIGHT, lw=0.8,
                                     shrinkA=3, shrinkB=3))
    # Label placed between the two endpoints on the log axis
    import math
    mid_y = math.exp((math.log(ing[1]) + math.log(ch[1])) / 2)
    axes[0].text(ch[0] - 0.12, mid_y, f"{ing[1] / ch[1]:.0f}x less\n(vs Ingest-Order)",
                 ha="right", va="center",
                 fontsize=6.0, color=HIGHLIGHT, fontweight="bold")
    axes[1].annotate(f"{ing[2] / ch[2]:.1f}x faster", xy=(ch[0], ch[2]), xytext=(1.0, 1650),
                     fontsize=6.6, color=HIGHLIGHT, fontweight="bold",
                     arrowprops=dict(arrowstyle="->", color=HIGHLIGHT, lw=0.7))
    axes[0].set_title("(a) Storage read (GB, log)", loc="left", fontsize=7.4)
    axes[1].set_title("(b) Mean latency (ms)", loc="left", fontsize=7.4)
    for ax in axes:
        ax.set_xlabel("Dataset size (GB)", fontsize=6.8)
        ax.tick_params(labelsize=6.3)
        ax.grid(color=GRID, linewidth=0.5)
        ax.set_axisbelow(True)
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, ncol=2, fontsize=6.0, loc="upper center", bbox_to_anchor=(0.5, 1.0),
               handlelength=2.2, columnspacing=0.8)
    fig.tight_layout(w_pad=1.0, rect=(0, 0, 1, 0.84))
    _save(fig, out, "fig_scalability2")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results-dir", default="eval/results/paper")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    fig_overview(a.results_dir, a.out)
    fig_timeline2(a.results_dir, a.out)
    fig_scalability2(a.results_dir, a.out)


if __name__ == "__main__":
    main()
