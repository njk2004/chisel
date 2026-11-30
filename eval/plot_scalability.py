#!/usr/bin/env python3
"""
Plots CHISEL vs. baselines across the [10, 30, 60, 124]-file scaling axis.
Produces Fig 11 (scalability) with four panels:
  - Mean latency vs. dataset size
  - Mean scan I/O vs. dataset size
  - Storage overhead vs. dataset size
  - Reorganization cost (total_rewrite_overhead_s) vs. dataset size

This corresponds to the dataset-size analog of Pixels' Section VII-H.
Note: ingest_order and static_compaction show roughly linear scan I/O growth
      (no pruning benefit scales with data size); chisel and static_zorder
      should grow more slowly on their sorted column.
"""
import argparse
import json
import os
from collections import defaultdict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

COLORS = {
    "ingest_order":      "#94a3b8",
    "static_compaction": "#60a5fa",
    "static_zorder":     "#fbbf24",
    "static_zorder_alt": "#fb923c",
    "pixels_style":      "#f472b6",
    "chisel":            "#34d399",
}
DEFAULT_COLOR = "#9ca3af"


def color_for(name):
    return COLORS.get(name, DEFAULT_COLOR)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--results-json",
                        default="eval/results/scalability/eval_results_scalability.json")
    parser.add_argument("--output-dir", default="eval/results/scalability")
    args = parser.parse_args()

    with open(args.results_json) as f:
        results = json.load(f)

    os.makedirs(args.output_dir, exist_ok=True)

    # Build per-baseline series
    series = defaultdict(lambda: defaultdict(list))
    for r in results:
        n = int(r.get("run_label", "n0").lstrip("n"))
        series[r["baseline"]]["latency_mean_ms"].append((n, r.get("latency_mean_ms", 0)))
        series[r["baseline"]]["scan_bytes_mean"].append(
            (n, r.get("scan_bytes_mean", 0) / 1e6))
        series[r["baseline"]]["storage_gb"].append(
            (n, (r.get("storage_layout_bytes", r.get("storage_overhead_bytes", 0)) +
                 r.get("storage_cache_bytes", 0)) / 1e9))
        series[r["baseline"]]["reorg_cost_s"].append(
            (n, r.get("total_rewrite_overhead_s", r.get("reorg_overhead_seconds_total", 0))))

    metrics = [
        ("latency_mean_ms",  "Mean Latency (ms)",    "Latency vs. Dataset Size"),
        ("scan_bytes_mean",  "Mean Scan I/O (MB)",   "Scan I/O vs. Dataset Size"),
        ("storage_gb",       "Storage Used (GB)",    "Storage vs. Dataset Size"),
        ("reorg_cost_s",     "Rewrite Overhead (s)", "Rewrite Cost vs. Dataset Size"),
    ]

    fig, axes = plt.subplots(1, 4, figsize=(20, 4))
    for ax, (metric, ylabel, title) in zip(axes, metrics):
        for baseline, data in series.items():
            pts = sorted(data[metric])
            xs = [p[0] for p in pts]
            ys = [p[1] for p in pts]
            ax.plot(xs, ys, marker="o", label=baseline, color=color_for(baseline))
        ax.set_xlabel("Number of files (dataset size)")
        ax.set_ylabel(ylabel)
        ax.set_title(title)
        ax.legend(fontsize=7)
        ax.grid(alpha=0.3)

    fig.suptitle("Fig 11: Scalability Results (all baselines, dataset-size axis)", fontsize=11)
    fig.tight_layout()
    out_path = os.path.join(args.output_dir, "fig11_scalability.png")
    fig.savefig(out_path, dpi=180)
    plt.close(fig)
    print(f"Wrote {out_path}")


if __name__ == "__main__":
    main()
