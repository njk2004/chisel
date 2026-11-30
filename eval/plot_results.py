#!/usr/bin/env python3
"""
Generates all paper-ready figures from eval_results_real.json.

All plotted values come directly from actual experiment output — no values
are fabricated or hard-coded. Non-adaptive baselines are labeled
"Not adaptive" rather than shown as zero for adaptation-lag figures.

Figures produced (matching requirements 15):
  Fig 1:  P50/P95/P99 latency comparison (all baselines)
  Fig 2:  Scan I/O comparison (P50/P95/P99, all baselines)
  Fig 3:  Workload-shift scan I/O and latency over query index
  Fig 4:  Adaptation lag comparison (with "Not adaptive" label)
  Fig 5:  Genuine CHISEL ablation study (all 6 variants)
  Fig 6:  Storage budget sweep (scan I/O, latency, budget utilization)
  Fig 7:  Cache vs. layout budget allocation over time (budget_snapshots)
  Fig 8:  Storage overhead comparison (layout + cache, fair accounting)
  Fig 9:  Reorganization amortization/payback
  Fig 10: Storage vs. scan-I/O tradeoff (Pareto scatter)
  Fig 11: Scalability
  Fig 12: Latency CDF (CHISEL vs baselines)
  Fig 13: Cache behavior over time (hit ratio + cache allocation)
  Fig 14: Latency breakdown (query vs cache-materialization per baseline)
"""
import argparse
import json
import os
from collections import defaultdict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
import matplotlib.gridspec as gridspec
import numpy as np

# ---------------------------------------------------------------------------
# Style
# ---------------------------------------------------------------------------

COLORS = {
    "ingest_order":              "#94a3b8",
    "static_compaction":         "#60a5fa",
    "static_zorder":             "#fbbf24",
    "static_zorder_alt":         "#fb923c",
    "pixels_style":              "#f472b6",
    "chisel":                    "#34d399",
    "chisel_no_cache":           "#a78bfa",
    "chisel_no_hot_col_sort":    "#6ee7b7",
    "chisel_no_compaction":      "#c4b5fd",
    "chisel_no_budget_mgr":      "#5eead4",
    "chisel_no_smart_trigger":   "#fcd34d",
    "chisel_no_incremental":     "#f9a8d4",
    "chisel_no_adaptation":      "#e879f9",
    "chisel_no_sort":            "#6ee7b7",
    "chisel_profiler_only":      "#c4b5fd",
    "chisel_no_budget":          "#5eead4",
    "chisel_no_decay":           "#fda4af",
    "chisel_no_amortization":    "#fdba74",
    "chisel_no_file_skipping":   "#93c5fd",
    "static_oracle":             "#78716c",
}
DEFAULT_COLOR = "#9ca3af"

NOT_ADAPTIVE = "not_adaptive"

DPI = 200
FIGSIZE_SINGLE = (6, 4)
FIGSIZE_WIDE = (10, 4)
FIGSIZE_TALL = (7, 6)

LABEL_MAP = {
    "ingest_order":              "Ingest Order",
    "static_compaction":         "Static Compaction",
    "static_zorder":             "Static-Sort",
    "static_zorder_alt":         "Static-Sort-Alt",
    "pixels_style":              "Compact+Cache",
    "chisel":                    "CHISEL",
    "chisel_no_cache":           "No Cache",
    "chisel_no_hot_col_sort":    "No Adaptive Reorg",
    "chisel_no_compaction":      "No Compaction",
    "chisel_no_budget_mgr":      "No Budget Mgr",
    "chisel_no_smart_trigger":   "No Smart Trigger",
    "chisel_no_incremental":     "No Incremental",
    "chisel_no_adaptation":      "No Adaptation",
    "chisel_no_sort":            "No Sort",
    "chisel_profiler_only":      "Profiler Only",
    "chisel_no_budget":          "No Budget",
    "chisel_no_decay":           "No Decay",
    "chisel_no_amortization":    "No Amortization",
    "chisel_no_file_skipping":   "No File Skipping",
    "static_oracle":             "Static Oracle",
}


def _label(name):
    return LABEL_MAP.get(name, name)


def load(path):
    with open(path) as f:
        return json.load(f)


def color_for(name):
    return COLORS.get(name, DEFAULT_COLOR)


def _mb(b):
    return b / 1e6 if b else 0.0


def _gb(b):
    return b / 1e9 if b else 0.0


def percentile(values, pct):
    if not values:
        return 0.0
    s = sorted(values)
    k = max(0, min(len(s) - 1, int(round(pct / 100.0 * (len(s) - 1)))))
    return s[k]


# ---------------------------------------------------------------------------
# Fig 1: P50/P95/P99 latency comparison
# ---------------------------------------------------------------------------

def fig1_latency_comparison(results, out_dir):
    labels = [r["baseline"] for r in results]
    p50 = [r.get("latency_p50_ms", 0) for r in results]
    p95 = [r.get("latency_p95_ms", 0) for r in results]
    p99 = [r.get("latency_p99_ms", 0) for r in results]

    x = np.arange(len(labels))
    w = 0.25
    fig, ax = plt.subplots(figsize=FIGSIZE_WIDE)
    ax.bar(x - w, p50, w, label="P50", color=[color_for(n) for n in labels])
    ax.bar(x,     p95, w, label="P95", color=[color_for(n) for n in labels], alpha=0.7)
    ax.bar(x + w, p99, w, label="P99", color=[color_for(n) for n in labels], alpha=0.45)
    ax.set_xticks(x)
    ax.set_xticklabels([_label(n) for n in labels], rotation=25, ha="right", fontsize=8)
    ax.set_ylabel("Latency (ms)")
    ax.set_title("Fig 1: Query Latency Comparison (P50 / P95 / P99)")
    ax.legend()
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    _save(fig, out_dir, "fig1_latency_comparison")


# ---------------------------------------------------------------------------
# Fig 2: Scan I/O comparison
# ---------------------------------------------------------------------------

def fig2_scan_io_comparison(results, out_dir):
    labels = [r["baseline"] for r in results]
    p50 = [_mb(r.get("scan_bytes_p50", 0)) for r in results]
    p95 = [_mb(r.get("scan_bytes_p95", 0)) for r in results]
    p99 = [_mb(r.get("scan_bytes_p99", 0)) for r in results]
    mean = [_mb(r.get("scan_bytes_mean", 0)) for r in results]

    x = np.arange(len(labels))
    w = 0.2
    fig, ax = plt.subplots(figsize=FIGSIZE_WIDE)
    ax.bar(x - 1.5*w, p50,  w, label="P50",  color=[color_for(n) for n in labels])
    ax.bar(x - 0.5*w, mean, w, label="Mean", color=[color_for(n) for n in labels], alpha=0.8)
    ax.bar(x + 0.5*w, p95,  w, label="P95",  color=[color_for(n) for n in labels], alpha=0.6)
    ax.bar(x + 1.5*w, p99,  w, label="P99",  color=[color_for(n) for n in labels], alpha=0.4)
    ax.set_xticks(x)
    ax.set_xticklabels([_label(n) for n in labels], rotation=25, ha="right", fontsize=8)
    ax.set_ylabel("Scan I/O (MB)")
    ax.set_title("Fig 2: Scan I/O Comparison (P50 / Mean / P95 / P99)")
    ax.legend()
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    _save(fig, out_dir, "fig2_scan_io_comparison")


# ---------------------------------------------------------------------------
# Fig 3: Workload-shift scan I/O and latency timeline
# ---------------------------------------------------------------------------

def fig3_workload_shift_timeline(results, out_dir):
    target = ["ingest_order", "static_zorder", "chisel"]
    by_name = {r["baseline"]: r for r in results}

    fig, (ax_io, ax_lat) = plt.subplots(2, 1, figsize=(11, 7), sharex=True)

    for name in target:
        if name not in by_name:
            continue
        r = by_name[name]
        detail = r.get("per_query_detail", [])
        if not detail:
            continue
        xs = [q.get("query_index", i) for i, q in enumerate(detail)]
        io_mb = [_mb(q["bytes_read"]) if q.get("bytes_read") is not None else None for q in detail]
        lat = [q["latency_ms"] for q in detail]

        xs_io = [x for x, v in zip(xs, io_mb) if v is not None]
        ys_io = [v for v in io_mb if v is not None]
        ax_io.plot(xs_io, ys_io, label=_label(name), color=color_for(name), alpha=0.75, linewidth=1.2)
        ax_lat.plot(xs, lat, label=_label(name), color=color_for(name), alpha=0.75, linewidth=1.2)

    # Phase boundaries and reorg events from CHISEL
    chisel = by_name.get("chisel")
    if chisel:
        detail = chisel.get("per_query_detail", [])
        phases_seen = set()
        for q in detail:
            p = q.get("phase")
            if p not in phases_seen:
                phases_seen.add(p)
                if p != "phase1":
                    qidx = q.get("query_index", 0)
                    for ax in (ax_io, ax_lat):
                        ax.axvline(qidx, color="gray", linestyle="--", linewidth=1.2,
                                   alpha=0.8, label=f"Workload shift ({p})" if ax is ax_io else "")

        for ev in chisel.get("reorg_events", []):
            if ev.get("failed") or ev.get("status") == "failed":
                continue
            qidx = ev.get("query_index", 0)
            for ax in (ax_io, ax_lat):
                ax.axvline(qidx, color="#ef4444", linestyle=":", linewidth=1.8,
                           alpha=0.85, label="CHISEL reorg activated" if ax is ax_io else "")

    ax_io.set_ylabel("Scan I/O (MB)")
    ax_io.set_title("Fig 3: Workload-Shift — Scan I/O over Query Index")
    _dedup_legend(ax_io, fontsize=8)
    ax_io.grid(alpha=0.3)

    ax_lat.set_ylabel("Latency (ms)")
    ax_lat.set_xlabel("Query index")
    ax_lat.set_title("Fig 3 (lower): Latency over Query Index (query latency only; reorg is async)")
    _dedup_legend(ax_lat, fontsize=8)
    ax_lat.grid(alpha=0.3)

    fig.tight_layout()
    _save(fig, out_dir, "fig3_workload_shift_timeline")


# ---------------------------------------------------------------------------
# Fig 4: Adaptation lag
# ---------------------------------------------------------------------------

def fig4_adaptation_lag(results, out_dir):
    fig, axes = plt.subplots(1, 2, figsize=(11, 4))
    phases = ["phase2", "phase3"]
    phase_labels = ["Phase 2 shift", "Phase 3 shift"]
    cap = 350

    for ax, phase, plabel in zip(axes, phases, phase_labels):
        labels, heights, hatches, bar_colors, annots = [], [], [], [], []
        for r in results:
            lag_dict = r.get("adaptation_lag", {})
            lag = lag_dict.get(phase)
            name = r["baseline"]
            labels.append(_label(name))
            bar_colors.append(color_for(name))
            if lag == NOT_ADAPTIVE or lag is None:
                heights.append(cap)
                hatches.append("///")
                annots.append("Not\nadaptive")
            else:
                heights.append(lag)
                hatches.append("")
                annots.append(str(lag))

        x = np.arange(len(labels))
        bars = ax.bar(x, heights, color=bar_colors, edgecolor="black", linewidth=0.5)
        for bar, hatch, annot in zip(bars, hatches, annots):
            bar.set_hatch(hatch)
            if annot:
                ax.text(bar.get_x() + bar.get_width() / 2,
                        min(bar.get_height() * 0.55, cap * 0.55),
                        annot, ha="center", va="center", fontsize=7,
                        color="black", fontweight="bold")
        ax.set_xticks(x)
        ax.set_xticklabels(labels, rotation=25, ha="right", fontsize=8)
        ax.set_ylabel("Queries until scan cost drops 50%")
        ax.set_title(f"Fig 4: Adaptation Lag — {plabel}")
        ax.set_ylim(0, cap * 1.15)
        ax.grid(axis="y", alpha=0.3)

    fig.tight_layout()
    _save(fig, out_dir, "fig4_adaptation_lag")


# ---------------------------------------------------------------------------
# Fig 5: Genuine CHISEL ablation study
# ---------------------------------------------------------------------------

def fig5_ablation_study(results, out_dir):
    ablation_names = {
        "chisel",
        "chisel_no_cache",
        "chisel_no_sort",
        "chisel_profiler_only",
        "chisel_no_budget",
        "chisel_no_adaptation",
        "chisel_no_decay",
        "chisel_no_amortization",
        "chisel_no_file_skipping",
        "chisel_no_smart_trigger",
    }
    ablation_results = [r for r in results if r["baseline"] in ablation_names]
    if not ablation_results:
        print("Fig 5: no ablation results, skipping")
        return

    labels = [_label(r["baseline"]) for r in ablation_results]
    lat_p50   = [r.get("latency_p50_ms", 0) for r in ablation_results]
    lat_p95   = [r.get("latency_p95_ms", 0) for r in ablation_results]
    io_mean   = [_mb(r.get("scan_bytes_mean", 0)) for r in ablation_results]
    io_p95    = [_mb(r.get("scan_bytes_p95", 0)) for r in ablation_results]
    hit_ratio = [r.get("cache_hit_ratio", 0) * 100 for r in ablation_results]
    reorg_s   = [r.get("reorg_overhead_seconds_total", 0) for r in ablation_results]

    x = np.arange(len(labels))
    w = 0.38
    fig, axes = plt.subplots(2, 3, figsize=(16, 8))

    def _bar(ax, vals, title, ylabel, alpha2=None, vals2=None, label1="", label2=""):
        cols = [color_for(ablation_results[i]["baseline"]) for i in range(len(labels))]
        ax.bar(x - w/2 if vals2 else x, vals, w, color=cols, label=label1)
        if vals2 is not None:
            ax.bar(x + w/2, vals2, w, color=cols, alpha=0.5, label=label2)
            ax.legend(fontsize=7)
        ax.set_xticks(x)
        ax.set_xticklabels(labels, rotation=30, ha="right", fontsize=7)
        ax.set_ylabel(ylabel)
        ax.set_title(title, fontsize=9)
        ax.grid(axis="y", alpha=0.3)

    _bar(axes[0, 0], lat_p50, "P50 Latency (ms)", "ms",
         vals2=lat_p95, label1="P50", label2="P95")
    _bar(axes[0, 1], io_mean, "Mean Scan I/O (MB)", "MB",
         vals2=io_p95, label1="Mean", label2="P95")
    _bar(axes[0, 2], hit_ratio, "Cache Hit Ratio (%)", "%")
    _bar(axes[1, 0], reorg_s, "Total Reorg Wall Time (s)", "s")

    storage_gb = [_gb(r.get("storage_layout_bytes", 0)) for r in ablation_results]
    cache_gb   = [_gb(r.get("storage_cache_bytes", 0)) for r in ablation_results]
    cols = [color_for(ablation_results[i]["baseline"]) for i in range(len(labels))]
    axes[1, 1].bar(x, storage_gb, label="Layout", color=cols)
    axes[1, 1].bar(x, cache_gb, bottom=storage_gb, label="Cache", color=cols, alpha=0.5, hatch="//")
    axes[1, 1].set_xticks(x)
    axes[1, 1].set_xticklabels(labels, rotation=30, ha="right", fontsize=7)
    axes[1, 1].set_ylabel("Storage (GB)")
    axes[1, 1].set_title("Storage (Layout + Cache)", fontsize=9)
    axes[1, 1].legend(fontsize=7)
    axes[1, 1].grid(axis="y", alpha=0.3)

    reorg_cnt = [r.get("reorg_count", 0) for r in ablation_results]
    _bar(axes[1, 2], reorg_cnt, "Reorganization Count", "#")

    fig.suptitle("Fig 5: CHISEL Genuine Ablation Study (each component's contribution)", fontsize=11)
    fig.tight_layout()
    _save(fig, out_dir, "fig5_ablation_study")


# ---------------------------------------------------------------------------
# Fig 6: Budget sweep
# ---------------------------------------------------------------------------

def fig6_budget_sweep(results, out_dir, sweep_path=None):
    sweep_data = []
    if sweep_path and os.path.exists(sweep_path):
        sweep_data = load(sweep_path)
    else:
        sweep_data = [r for r in results if r.get("is_budget_sweep")]
    if not sweep_data:
        print("Fig 6: no budget sweep data, skipping")
        return

    sweep_data.sort(key=lambda r: r.get("budget_sweep_bytes", 0))
    GiB = 1024**3
    budgets_gib = [r.get("budget_sweep_bytes", 0) / GiB for r in sweep_data]
    lat_p50 = [r.get("latency_p50_ms", 0) for r in sweep_data]
    lat_p95 = [r.get("latency_p95_ms", 0) for r in sweep_data]
    io_mean = [_mb(r.get("scan_bytes_mean", 0)) for r in sweep_data]
    io_p95  = [_mb(r.get("scan_bytes_p95", 0)) for r in sweep_data]
    layout_gb = [_gb(r.get("storage_layout_bytes", 0)) for r in sweep_data]
    cache_gb  = [_gb(r.get("storage_cache_bytes", 0)) for r in sweep_data]
    reorg_s   = [r.get("reorg_overhead_seconds_total", 0) for r in sweep_data]
    reorg_cnt = [r.get("reorg_count", 0) for r in sweep_data]

    fig, axes = plt.subplots(2, 3, figsize=(16, 8))

    axes[0, 0].plot(budgets_gib, io_mean, "o-", color="#34d399", label="Mean")
    axes[0, 0].plot(budgets_gib, io_p95,  "s--", color="#34d399", alpha=0.6, label="P95")
    axes[0, 0].set_xlabel("Storage Budget (GiB)")
    axes[0, 0].set_ylabel("Scan I/O (MB)")
    axes[0, 0].set_title("Scan I/O vs. Budget")
    axes[0, 0].legend(); axes[0, 0].grid(alpha=0.3)

    axes[0, 1].plot(budgets_gib, lat_p50, "o-", color="#60a5fa", label="P50")
    axes[0, 1].plot(budgets_gib, lat_p95, "s--", color="#60a5fa", alpha=0.6, label="P95")
    axes[0, 1].set_xlabel("Storage Budget (GiB)")
    axes[0, 1].set_ylabel("Latency (ms)")
    axes[0, 1].set_title("Latency vs. Budget")
    axes[0, 1].legend(); axes[0, 1].grid(alpha=0.3)

    x = np.arange(len(budgets_gib))
    axes[0, 2].bar(x, layout_gb, label="Layout", color="#34d399")
    axes[0, 2].bar(x, cache_gb, bottom=layout_gb, label="Cache", color="#f472b6")
    axes[0, 2].set_xticks(x)
    axes[0, 2].set_xticklabels([f"{b:.0f} GiB" for b in budgets_gib], rotation=20, fontsize=8)
    axes[0, 2].set_ylabel("Storage Used (GB)")
    axes[0, 2].set_title("Cache vs. Layout Allocation")
    axes[0, 2].legend(); axes[0, 2].grid(axis="y", alpha=0.3)

    axes[1, 0].plot(budgets_gib, reorg_s, "o-", color="#f87171")
    axes[1, 0].set_xlabel("Storage Budget (GiB)")
    axes[1, 0].set_ylabel("Total Reorg Wall Time (s)")
    axes[1, 0].set_title("Reorganization Cost vs. Budget")
    axes[1, 0].grid(alpha=0.3)

    axes[1, 1].plot(budgets_gib, reorg_cnt, "o-", color="#fbbf24")
    axes[1, 1].set_xlabel("Storage Budget (GiB)")
    axes[1, 1].set_ylabel("Number of Reorgs")
    axes[1, 1].set_title("Reorganization Count vs. Budget")
    axes[1, 1].grid(alpha=0.3)

    # Budget utilization
    util = [_gb(r.get("storage_layout_bytes", 0) + r.get("storage_cache_bytes", 0)) /
            max(0.001, r.get("budget_sweep_bytes", 1) / GiB)
            for r in sweep_data]
    axes[1, 2].plot(budgets_gib, util, "o-", color="#a78bfa")
    axes[1, 2].set_xlabel("Storage Budget (GiB)")
    axes[1, 2].set_ylabel("Budget Utilization (fraction)")
    axes[1, 2].set_title("Budget Utilization vs. Budget")
    axes[1, 2].grid(alpha=0.3)

    fig.suptitle("Fig 6: Storage Budget Sweep (CHISEL, 2–12 GiB)", fontsize=11)
    fig.tight_layout()
    _save(fig, out_dir, "fig6_budget_sweep")


# ---------------------------------------------------------------------------
# Fig 7: Cache vs. layout budget allocation over time
# ---------------------------------------------------------------------------

def fig7_budget_allocation_over_time(results, out_dir):
    chisel = next((r for r in results if r["baseline"] == "chisel"), None)
    if not chisel:
        print("Fig 7: no CHISEL results, skipping")
        return
    snapshots = chisel.get("budget_snapshots", [])
    if not snapshots:
        print("Fig 7: no budget_snapshots, skipping")
        return

    xs = [s["query_index"] for s in snapshots]
    layout_gb = [_gb(s.get("layout_bytes", 0)) for s in snapshots]
    cache_gb  = [_gb(s.get("cache_bytes", 0)) for s in snapshots]
    max_gb    = _gb(chisel.get("budget_max_bytes") or 0)

    fig, ax = plt.subplots(figsize=FIGSIZE_WIDE)
    if len(xs) >= 2:
        ax.stackplot(xs, layout_gb, cache_gb,
                     labels=["Layout bytes", "Cache bytes"],
                     colors=["#34d399", "#f472b6"], alpha=0.8)
    if max_gb > 0:
        ax.axhline(max_gb, color="#ef4444", linestyle="--", linewidth=1.2,
                   label=f"Budget max ({max_gb:.1f} GB)")

    for ev in chisel.get("reorg_events", []):
        if not ev.get("failed") and ev.get("status") != "failed":
            ax.axvline(ev["query_index"], color="#ef4444", linestyle=":", linewidth=1.5, alpha=0.7)

    ax.set_xlabel("Query index")
    ax.set_ylabel("Storage used (GB)")
    ax.set_title("Fig 7: CHISEL Cache vs. Layout Budget Allocation over Time")
    ax.legend(loc="upper left", fontsize=8)
    ax.grid(alpha=0.3)
    fig.tight_layout()
    _save(fig, out_dir, "fig7_budget_allocation_over_time")


# ---------------------------------------------------------------------------
# Fig 8: Storage overhead comparison (fair accounting)
# ---------------------------------------------------------------------------

def fig8_storage_overhead(results, out_dir):
    labels = [r["baseline"] for r in results]
    layout_gb = [_gb(r.get("storage_layout_bytes", 0)) for r in results]
    cache_gb  = [_gb(r.get("storage_cache_bytes", 0)) for r in results]

    # Storage overhead % (requires storage_accounting)
    overhead_pct = []
    for r in results:
        acct = r.get("storage_accounting", {})
        overhead_pct.append(acct.get("storage_overhead_pct", 0.0))

    x = np.arange(len(labels))
    fig, axes = plt.subplots(1, 2, figsize=(13, 4))

    cols = [color_for(n) for n in labels]
    axes[0].bar(x, layout_gb, label="Layout bytes", color=cols)
    axes[0].bar(x, cache_gb, bottom=layout_gb, label="Cache bytes",
                color=cols, alpha=0.5, hatch="//")
    axes[0].set_xticks(x)
    axes[0].set_xticklabels([_label(n) for n in labels], rotation=25, ha="right", fontsize=8)
    axes[0].set_ylabel("Storage (GB)")
    axes[0].set_title("Fig 8a: Layout + Cache Storage per Baseline")
    axes[0].legend()
    axes[0].grid(axis="y", alpha=0.3)

    axes[1].bar(x, overhead_pct, color=cols)
    axes[1].set_xticks(x)
    axes[1].set_xticklabels([_label(n) for n in labels], rotation=25, ha="right", fontsize=8)
    axes[1].set_ylabel("Storage Overhead (% of original dataset)")
    axes[1].set_title("Fig 8b: Storage Overhead %\n(additional bytes / original dataset)")
    axes[1].grid(axis="y", alpha=0.3)

    fig.tight_layout()
    _save(fig, out_dir, "fig8_storage_overhead")


# ---------------------------------------------------------------------------
# Fig 9: Reorganization amortization / payback
# ---------------------------------------------------------------------------

def fig9_reorg_amortization(results, out_dir):
    chisel = next((r for r in results if r["baseline"] == "chisel"), None)
    if not chisel:
        print("Fig 9: no CHISEL results, skipping")
        return
    amort = chisel.get("reorg_amortization", [])
    if not amort:
        print("Fig 9: no reorg_amortization data, skipping")
        return

    fig, axes = plt.subplots(1, 2, figsize=(13, 5))

    # Left: cost vs. cumulative saving
    ax = axes[0]
    xs = range(len(amort))
    costs = [ev.get("rewrite_cost_bytes", 0) / 1e6 for ev in amort]
    savings = [ev.get("cumulative_saving_bytes", 0) / 1e6 for ev in amort]
    paybacks = [ev.get("empirical_payback_queries") or ev.get("estimated_payback_queries") for ev in amort]
    cols_list = [color_for("chisel"), "#f87171"]

    for i, ev in enumerate(amort):
        col = ev.get("column", "?")
        at_q = ev.get("reorg_at_query", 0)
        ax.bar(i - 0.2, costs[i], 0.38, label="Rewrite cost" if i == 0 else "", color="#f87171")
        ax.bar(i + 0.2, savings[i], 0.38, label="Cum. I/O saving" if i == 0 else "", color="#34d399")
        pb = paybacks[i]
        annot = f"payback={pb}q" if pb else "no payback"
        ax.text(i, max(costs[i], savings[i]) * 1.05 + 0.5, f"q={at_q}\n{annot}",
                ha="center", fontsize=7)

    ax.set_xticks(range(len(amort)))
    ax.set_xticklabels([ev.get("column", "?") for ev in amort], fontsize=9)
    ax.set_ylabel("MB")
    ax.set_title("Fig 9a: Reorg Cost vs. Cumulative I/O Saving")
    ax.legend()
    ax.grid(axis="y", alpha=0.3)

    # Right: background reorg duration vs query overlap
    ax2 = axes[1]
    dur = [ev.get("background_duration_s", 0) for ev in amort]
    overlap = [ev.get("queries_during_reorg", 0) for ev in amort]
    pct = [ev.get("pct_dataset_rewritten", 100.0) for ev in amort]
    cols_bar = [color_for("chisel")] * len(amort)
    ax2.bar(range(len(amort)), dur, color="#60a5fa", label="Background duration (s)")
    for i, (d, o) in enumerate(zip(dur, overlap)):
        ax2.text(i, d + 0.5, f"{o}q\noverlap\n{pct[i]:.0f}% rewritten",
                 ha="center", fontsize=6.5)
    ax2.set_xticks(range(len(amort)))
    ax2.set_xticklabels([ev.get("column", "?") for ev in amort])
    ax2.set_ylabel("Seconds")
    ax2.set_title("Fig 9b: Async Reorg Duration & Query Overlap")
    ax2.legend()
    ax2.grid(axis="y", alpha=0.3)

    fig.tight_layout()
    _save(fig, out_dir, "fig9_reorg_amortization")


# ---------------------------------------------------------------------------
# Fig 10: Storage vs. I/O tradeoff (Pareto scatter)
# ---------------------------------------------------------------------------

def fig10_storage_vs_io_tradeoff(results, out_dir):
    fig, ax = plt.subplots(figsize=FIGSIZE_SINGLE)
    for r in results:
        name = r["baseline"]
        storage_gb = _gb(r.get("storage_layout_bytes", 0) + r.get("storage_cache_bytes", 0))
        io_mb = _mb(r.get("scan_bytes_mean", 0))
        ax.scatter(storage_gb, io_mb, color=color_for(name), s=140, zorder=5,
                   label=_label(name))
        ax.annotate(_label(name), (storage_gb, io_mb),
                    textcoords="offset points", xytext=(5, 5), fontsize=7)

    ax.set_xlabel("Total Storage Used (GB)")
    ax.set_ylabel("Mean Scan I/O (MB)")
    ax.set_title("Fig 10: Storage vs. I/O Trade-off")
    ax.grid(alpha=0.3)
    fig.tight_layout()
    _save(fig, out_dir, "fig10_storage_vs_io_tradeoff")


# ---------------------------------------------------------------------------
# Fig 11: Scalability
# ---------------------------------------------------------------------------

def fig11_scalability(scalability_path, out_dir):
    if not scalability_path or not os.path.exists(scalability_path):
        print("Fig 11: no scalability results JSON, skipping")
        return

    results = load(scalability_path)
    series = defaultdict(lambda: defaultdict(list))
    for r in results:
        n = int(r.get("run_label", "n0").lstrip("n"))
        series[r["baseline"]]["latency_mean_ms"].append((n, r.get("latency_mean_ms", 0)))
        series[r["baseline"]]["scan_bytes_mean"].append((n, _mb(r.get("scan_bytes_mean", 0))))
        series[r["baseline"]]["storage_gb"].append(
            (n, _gb(r.get("storage_layout_bytes", 0) + r.get("storage_cache_bytes", 0))))

    fig, axes = plt.subplots(1, 3, figsize=(15, 4))
    metrics = [
        ("latency_mean_ms", "Mean Latency (ms)", "Latency vs. Dataset Size"),
        ("scan_bytes_mean", "Mean Scan I/O (MB)", "Scan I/O vs. Dataset Size"),
        ("storage_gb", "Storage Used (GB)", "Storage vs. Dataset Size"),
    ]
    for ax, (metric, ylabel, title) in zip(axes, metrics):
        for baseline, data in series.items():
            pts = sorted(data[metric])
            xs = [p[0] for p in pts]
            ys = [p[1] for p in pts]
            ax.plot(xs, ys, marker="o", label=_label(baseline), color=color_for(baseline))
        ax.set_xlabel("Number of files (dataset size proxy)")
        ax.set_ylabel(ylabel)
        ax.set_title(title)
        ax.legend(fontsize=7)
        ax.grid(alpha=0.3)

    fig.suptitle("Fig 11: Scalability Results", fontsize=11)
    fig.tight_layout()
    _save(fig, out_dir, "fig11_scalability")


# ---------------------------------------------------------------------------
# Fig 12: Latency CDF
# ---------------------------------------------------------------------------

def fig12_latency_cdf(results, out_dir):
    fig, axes = plt.subplots(1, 2, figsize=(13, 5))
    for r in results:
        name = r["baseline"]
        lats = sorted(q["latency_ms"] for q in r.get("per_query_detail", []))
        if not lats:
            continue
        cdf = np.linspace(0, 1, len(lats))
        axes[0].plot(lats, cdf, label=_label(name), color=color_for(name), linewidth=1.5)

        ios = sorted(q["bytes_read"] / 1e6 for q in r.get("per_query_detail", [])
                     if q.get("bytes_read") is not None)
        if ios:
            cdf2 = np.linspace(0, 1, len(ios))
            axes[1].plot(ios, cdf2, label=_label(name), color=color_for(name), linewidth=1.5)

    axes[0].set_xlabel("Latency (ms)")
    axes[0].set_ylabel("CDF")
    axes[0].set_title("Fig 12a: Latency CDF")
    axes[0].legend(fontsize=7)
    axes[0].grid(alpha=0.3)

    axes[1].set_xlabel("Scan I/O (MB)")
    axes[1].set_ylabel("CDF")
    axes[1].set_title("Fig 12b: Scan I/O CDF")
    axes[1].legend(fontsize=7)
    axes[1].grid(alpha=0.3)

    fig.tight_layout()
    _save(fig, out_dir, "fig12_latency_cdf")


# ---------------------------------------------------------------------------
# Fig 13: Cache behavior over time
# ---------------------------------------------------------------------------

def fig13_cache_behavior(results, out_dir):
    chisel = next((r for r in results if r["baseline"] == "chisel"), None)
    pixels = next((r for r in results if r["baseline"] == "pixels_style"), None)
    if not chisel and not pixels:
        print("Fig 13: no CHISEL or Pixels results, skipping")
        return

    fig, axes = plt.subplots(1, 2, figsize=(13, 5))

    # Left: cache allocation over time for CHISEL and Pixels
    for r, name in [(chisel, "chisel"), (pixels, "pixels_style")]:
        if r is None:
            continue
        snaps = r.get("budget_snapshots", [])
        if not snaps:
            continue
        xs = [s["query_index"] for s in snaps]
        cache_gb = [_gb(s.get("cache_bytes", 0)) for s in snaps]
        axes[0].plot(xs, cache_gb, label=_label(name), color=color_for(name),
                     linewidth=1.5, marker=".", markersize=3)

    axes[0].set_xlabel("Query index")
    axes[0].set_ylabel("Cache size (GB)")
    axes[0].set_title("Fig 13a: Cache Allocation over Time")
    axes[0].legend(fontsize=8)
    axes[0].grid(alpha=0.3)

    # Right: hit ratio bar comparison
    names = [r["baseline"] for r in results]
    hit_pct = [r.get("cache_hit_ratio", 0) * 100 for r in results]
    x = np.arange(len(names))
    cols = [color_for(n) for n in names]
    axes[1].bar(x, hit_pct, color=cols)
    axes[1].set_xticks(x)
    axes[1].set_xticklabels([_label(n) for n in names], rotation=25, ha="right", fontsize=8)
    axes[1].set_ylabel("Cache Hit Ratio (%)")
    axes[1].set_title("Fig 13b: Cache Hit Ratio per Baseline")
    axes[1].grid(axis="y", alpha=0.3)

    fig.tight_layout()
    _save(fig, out_dir, "fig13_cache_behavior")


# ---------------------------------------------------------------------------
# Fig 14: Latency breakdown
# ---------------------------------------------------------------------------

def fig14_latency_breakdown(results, out_dir):
    labels = [r["baseline"] for r in results]
    query_lat  = [r.get("latency_p50_ms", 0) for r in results]
    cache_mat  = [r.get("cache_materialization_time_s", 0) * 1000 for r in results]
    reorg_wall = [r.get("reorg_overhead_seconds_total", 0) * 1000 for r in results]

    x = np.arange(len(labels))
    fig, ax = plt.subplots(figsize=FIGSIZE_WIDE)
    ax.bar(x, query_lat, label="Query P50 latency (ms)", color=[color_for(n) for n in labels])
    ax.bar(x, cache_mat, bottom=query_lat, label="Cache materialization (ms)",
           color=[color_for(n) for n in labels], alpha=0.5, hatch="//")
    ax.bar(x, reorg_wall, bottom=[q + c for q, c in zip(query_lat, cache_mat)],
           label="Total reorg wall time (ms; async → separate from query lat)",
           color=[color_for(n) for n in labels], alpha=0.3, hatch="xx")
    ax.set_xticks(x)
    ax.set_xticklabels([_label(n) for n in labels], rotation=25, ha="right", fontsize=8)
    ax.set_ylabel("Time (ms)")
    ax.set_title("Fig 14: Latency Breakdown\n(Note: async reorg does NOT add to query latency)")
    ax.legend(fontsize=8)
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    _save(fig, out_dir, "fig14_latency_breakdown")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _dedup_legend(ax, **kwargs):
    handles, labels = ax.get_legend_handles_labels()
    seen = {}
    unique_h, unique_l = [], []
    for h, l in zip(handles, labels):
        if l not in seen:
            seen[l] = True
            unique_h.append(h)
            unique_l.append(l)
    ax.legend(unique_h, unique_l, **kwargs)


def _save(fig, out_dir, name):
    for ext in ("png", "pdf"):
        path = os.path.join(out_dir, f"{name}.{ext}")
        fig.savefig(path, dpi=DPI, bbox_inches="tight")
    plt.close(fig)
    print(f"  → {os.path.join(out_dir, name)}.png/pdf")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--results-json", default="eval/results/eval_results_real.json")
    parser.add_argument("--budget-sweep-json", default=None)
    parser.add_argument("--scalability-json", default=None)
    parser.add_argument("--output-dir", default="eval/results")
    args = parser.parse_args()

    results = load(args.results_json)
    os.makedirs(args.output_dir, exist_ok=True)

    sweep_path = args.budget_sweep_json or os.path.join(
        os.path.dirname(args.results_json), "budget_sweep_results.json"
    )
    scalability_path = args.scalability_json or os.path.join(
        os.path.dirname(args.results_json), "scalability", "eval_results_scalability.json"
    )

    core_baselines = {
        "ingest_order", "static_compaction", "static_zorder",
        "static_zorder_alt", "pixels_style", "chisel",
    }
    core_results = [r for r in results
                    if r["baseline"] in core_baselines and not r.get("is_budget_sweep")]

    print("\n=== Generating figures ===")
    fig1_latency_comparison(core_results, args.output_dir)
    fig2_scan_io_comparison(core_results, args.output_dir)
    fig3_workload_shift_timeline(core_results, args.output_dir)
    fig4_adaptation_lag(core_results, args.output_dir)
    fig5_ablation_study(results, args.output_dir)
    fig6_budget_sweep(results, args.output_dir, sweep_path)
    fig7_budget_allocation_over_time(core_results, args.output_dir)
    fig8_storage_overhead(core_results, args.output_dir)
    fig9_reorg_amortization(core_results, args.output_dir)
    fig10_storage_vs_io_tradeoff(core_results, args.output_dir)
    fig11_scalability(scalability_path, args.output_dir)
    fig12_latency_cdf(core_results, args.output_dir)
    fig13_cache_behavior(core_results, args.output_dir)
    fig14_latency_breakdown(core_results, args.output_dir)

    print(f"\nAll figures written to {args.output_dir}")


if __name__ == "__main__":
    main()
