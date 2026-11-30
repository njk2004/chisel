#!/usr/bin/env python3
"""
Paper-ready tables (CSV + LaTeX) and the ablation figure, from one or more
result files. Pass several files for the same configuration (repeated runs
with different --seed) and every number becomes mean ± 95% CI.

  python eval/paper_report.py \\
      --results  eval/results/airline/rep*/eval_results_real.json \\
      --ablation eval/results/airline/rep*/ablation_results.json \\
      --sweep    eval/results/airline/sweeps/sweep_results.json \\
      --out      eval/results/airline/report

Outputs (only for the inputs given):
  table_main.{csv,tex}       overall comparison (storage-side + Spark bytes, latency, requests)
  table_phase.csv            mean storage MB/query per workload phase
  table_steady.{csv,tex}     queries CHISEL served from a matching layout, vs. every
                             other method on the SAME query indices
  table_cost.{csv,tex}       build/rewrite cost, storage, wall-clock break-even
  table_ablation.{csv,tex}   ablations, with change vs. full CHISEL
  table_sweep.csv            parameter sweeps
  fig_ablation.png           ablation bars (error bars = 95% CI when repeated)
"""
import argparse
import csv
import json
import math
import os
import statistics
from collections import OrderedDict, defaultdict

MB = 1e6
GB = 1e9

# Two-sided 95% Student-t critical values, df = n - 1.
_T95 = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365,
        8: 2.306, 9: 2.262, 10: 2.228, 15: 2.131, 20: 2.086, 30: 2.042}

NAMES = {
    "ingest_order": "Ingest-Order",
    "static_compaction": "Static-Compaction",
    "static_zorder": "Static-Sort",
    "static_zorder_alt": "Static-Sort-Alt",
    "static_oracle": "Static-Oracle",
    "delta_zorder": "Delta-ZOrder",
    "pixels_style": "Compact+Cache",
    "chisel": "CHISEL",
    "chisel_no_cache": "CHISEL-NoCache",
    "chisel_no_sort": "CHISEL-NoSort",
    "chisel_profiler_only": "CHISEL-ProfilerOnly",
    "chisel_no_budget": "CHISEL-NoBudget",
    "chisel_no_adaptation": "CHISEL-NoAdaptation",
    "chisel_no_decay": "CHISEL-NoDecay",
    "chisel_no_amortization": "CHISEL-NoAmortization",
    "chisel_no_file_skipping": "CHISEL-NoFileSkipping",
    "chisel_no_smart_trigger": "CHISEL-NoSmartTrigger",
}


def t95(n):
    df = n - 1
    if df <= 0:
        return float("nan")
    for k in sorted(_T95):
        if df <= k:
            return _T95[k]
    return 1.96


SPREAD = "ci"   # "ci": 95% CI half-width; "sd": standard deviation (use with 2 repeats)


def agg(values):
    """(mean, spread or None, n); spread is the 95% CI half-width or the SD (see SPREAD)."""
    vals = [v for v in values if v is not None and not (isinstance(v, float) and math.isnan(v))]
    if not vals:
        return None, None, 0
    m = statistics.mean(vals)
    if len(vals) < 2:
        return m, None, len(vals)
    sd = statistics.stdev(vals)
    return m, (sd if SPREAD == "sd" else t95(len(vals)) * sd / math.sqrt(len(vals))), len(vals)


def fmt(m, ci, digits=1):
    if m is None:
        return "–"
    s = f"{m:,.{digits}f}"
    return s if ci is None else f"{s} ± {ci:,.{digits}f}"


def load_many(paths):
    runs = []
    for p in paths or []:
        with open(p) as f:
            data = json.load(f)
        # Globs such as ablation_*.json also match the *_run_metadata.json /
        # *_validation_warnings.json side files; keep only result lists.
        if isinstance(data, list) and data and isinstance(data[0], dict) and "baseline" in data[0]:
            runs.append(data)
    return runs


def label_of(r):
    if r.get("is_sweep"):
        return f"chisel[{r.get('cost_model', 'profiler')}:{r['sweep_key']}={r['sweep_value']}]"
    return r["baseline"]


def group(runs):
    """label -> list of result dicts (one per run file)."""
    out = OrderedDict()
    for run in runs:
        seen = set()
        for r in run:
            lab = label_of(r)
            if lab in seen:      # a duplicate label inside one file: keep the first
                continue
            seen.add(lab)
            out.setdefault(lab, []).append(r)
    return out


def write_table(out_dir, stem, header, rows, tex=True, caption=""):
    with open(os.path.join(out_dir, f"{stem}.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    if tex:
        esc = lambda x: str(x).replace("±", r"$\pm$").replace("%", r"\%").replace("_", r"\_")
        lines = [r"\begin{table}[t]", r"\centering", r"\footnotesize",
                 r"\caption{" + caption + "}", r"\begin{tabular}{l" + "r" * (len(header) - 1) + "}",
                 r"\toprule", " & ".join(esc(h) for h in header) + r" \\", r"\midrule"]
        lines += [" & ".join(esc(c) for c in row) + r" \\" for row in rows]
        lines += [r"\bottomrule", r"\end{tabular}", r"\end{table}"]
        with open(os.path.join(out_dir, f"{stem}.tex"), "w", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
    print(f"wrote {stem}")


def metric(rs, key, scale=1.0):
    return agg([(r.get(key) / scale) if r.get(key) is not None else None for r in rs])


# ---------------------------------------------------------------------------

def table_main(groups, out_dir):
    header = ["Method", "Mean lat. (ms)", "P50 (ms)", "P95 (ms)", "P99 (ms)",
              "Storage read (GB)", "Storage/query (MB)", "Spark input (GB)",
              "GET req./query", "Tasks/query", "Cache hits (%)"]
    rows = []
    for lab, rs in groups.items():
        rows.append([
            NAMES.get(lab, lab),
            fmt(*metric(rs, "latency_mean_ms")[:2], 0),
            fmt(*metric(rs, "latency_p50_ms")[:2], 0),
            fmt(*metric(rs, "latency_p95_ms")[:2], 0),
            fmt(*metric(rs, "latency_p99_ms")[:2], 0),
            fmt(*metric(rs, "storage_bytes_total", GB)[:2], 2),
            fmt(*metric(rs, "storage_bytes_mean", MB)[:2], 1),
            fmt(*metric(rs, "scan_bytes_total", GB)[:2], 1),
            fmt(*metric(rs, "storage_get_requests_mean")[:2], 0),
            fmt(*metric(rs, "read_tasks_mean")[:2], 0),
            fmt(*agg([100 * r.get("cache_hit_ratio", 0) for r in rs])[:2], 1),
        ])
    n = max(len(rs) for rs in groups.values())
    write_table(out_dir, "table_main", header, rows,
                caption=f"Overall comparison ({n} run(s); ± is the 95\\% CI). Storage read is "
                        f"measured from the S3A connector and excludes in-memory cache scans; "
                        f"Spark input includes them.")


def table_phase(groups, out_dir):
    phases = sorted({p for rs in groups.values() for r in rs for p in r.get("phase_breakdown", {})})
    header = ["Method"] + [f"{p} storage MB/q" for p in phases] + [f"{p} lat. ms" for p in phases]
    rows = []
    for lab, rs in groups.items():
        row = [NAMES.get(lab, lab)]
        for key, scale, d in (("storage_bytes_mean", MB, 1), ("latency_mean_ms", 1, 0)):
            for p in phases:
                vals = [r.get("phase_breakdown", {}).get(p, {}).get(key) for r in rs]
                m, ci, _ = agg([v / scale if v is not None else None for v in vals])
                row.append(fmt(m, ci, d))
        rows.append(row)
    write_table(out_dir, "table_phase", header, rows, tex=False)


def _steady_indices(chisel_run):
    return {q["query_index"] for q in chisel_run.get("per_query_detail", [])
            if q.get("served_from") == "layout"}


def table_steady(runs, out_dir):
    """Per run file: the query indices CHISEL served from a matching layout,
    and every method's mean storage bytes / latency on exactly those indices."""
    per_label = defaultdict(lambda: {"storage": [], "lat": [], "n": []})
    for run in runs:
        by = OrderedDict()
        for r in run:
            if not r.get("is_sweep") and not r.get("is_ablation") and r["baseline"] not in by:
                by[r["baseline"]] = r
        if "chisel" not in by:
            continue
        idx = _steady_indices(by["chisel"])
        if not idx:
            continue
        for lab, r in by.items():
            qs = [q for q in r.get("per_query_detail", []) if q["query_index"] in idx]
            st = [q["storage_bytes_read"] for q in qs if q.get("storage_bytes_read") is not None]
            per_label[lab]["storage"].append(statistics.mean(st) / MB if st else None)
            per_label[lab]["lat"].append(statistics.mean(q["latency_ms"] for q in qs) if qs else None)
            per_label[lab]["n"].append(len(qs))
    if not per_label:
        return
    base = per_label.get("ingest_order")
    header = ["Method", "Queries", "Storage/query (MB)", "Mean lat. (ms)",
              "Storage vs Ingest-Order", "Latency vs Ingest-Order"]
    rows = []
    for lab, d in per_label.items():
        sm, sci, _ = agg(d["storage"])
        lm, lci, _ = agg(d["lat"])
        red_s = red_l = "–"
        if base and lab != "ingest_order":
            bs = agg(base["storage"])[0]
            bl = agg(base["lat"])[0]
            red_s = f"{bs / sm:.1f}x less" if sm and bs else "–"
            red_l = f"{bl / lm:.2f}x faster" if lm and bl else "–"
        rows.append([NAMES.get(lab, lab), int(statistics.mean(d["n"])), fmt(sm, sci, 1),
                     fmt(lm, lci, 0), red_s, red_l])
    write_table(out_dir, "table_steady", header, rows,
                caption="Steady state: the queries CHISEL served from a layout sorted on the "
                        "filtered column, and every method on the same query indices.")


def _peak_extra_bytes(r):
    """Peak layouts + cache held at any point (falls back to final values)."""
    peak = (r.get("storage_layout_bytes") or 0) + (r.get("storage_cache_bytes") or 0)
    for snap in r.get("budget_snapshots") or []:
        peak = max(peak, (snap.get("layout_bytes") or 0) + (snap.get("cache_bytes") or 0))
    return peak


def table_cost(groups, out_dir):
    ingest = groups.get("ingest_order")
    header = ["Method", "Build/rewrite (s)", "Written (GB)", "Read by build (GB)",
              "Final layouts (GB)", "Peak extra (GB)", "Storage I/O saved per extra GB",
              "Reorgs", "Query time saved vs Ingest (s)", "Net wall-clock (s)"]
    rows = []
    for lab, rs in groups.items():
        build = [r.get("setup_wall_time_s", 0) + r.get("reorg_overhead_seconds_total", 0) for r in rs]
        written = [(r.get("setup_bytes_written", 0) + r.get("reorg_bytes_written_total", 0)) / GB for r in rs]
        readb = [((r.get("setup_storage_bytes_read") or 0) + (r.get("reorg_storage_bytes_read_total") or 0)) / GB
                 for r in rs]
        saved = net = efficiency = [None]
        peak = [_peak_extra_bytes(r) / GB for r in rs]
        if ingest and all(i.get("storage_bytes_total") is not None for i in ingest):
            base_io = statistics.mean(i["storage_bytes_total"] for i in ingest)
            # Cache fills are storage reads too; count them against the method.
            efficiency = [((base_io - (r.get("storage_bytes_total") or 0)
                            - (r.get("cache_fill_storage_bytes") or 0)) / GB) / p if p > 0 else None
                          for r, p in zip(rs, peak)]
        if ingest:
            base_total = statistics.mean(i.get("latency_mean_ms", 0) * i.get("num_queries", 0) for i in ingest) / 1000
            saved = [base_total - r.get("latency_mean_ms", 0) * r.get("num_queries", 0) / 1000 for r in rs]
            net = [s - b for s, b in zip(saved, build)]
        rows.append([
            NAMES.get(lab, lab), fmt(*agg(build)[:2], 0), fmt(*agg(written)[:2], 2),
            fmt(*agg(readb)[:2], 2), fmt(*metric(rs, "storage_layout_bytes", GB)[:2], 2),
            fmt(*agg(peak)[:2], 2), fmt(*agg(efficiency)[:2], 2),
            fmt(*metric(rs, "reorg_count")[:2], 1), fmt(*agg(saved)[:2], 0), fmt(*agg(net)[:2], 0),
        ])
    write_table(out_dir, "table_cost", header, rows,
                caption="Layout build cost and wall-clock break-even. I/O saved per extra GB = storage "
                        "bytes read below Ingest-Order (net of cache fills) per GB of peak extra "
                        "storage (layouts + cache). Net wall-clock = query time saved minus "
                        "build/rewrite time (positive = paid back).")


def _lag_str(rs, phase):
    vals = []
    for r in rs:
        v = (r.get("adaptation_lag") or {}).get(phase)
        vals.append(v if isinstance(v, (int, float)) else None)
    m, ci, n = agg(vals)
    if n == 0:
        return "never"
    return fmt(m, ci, 1) + ("" if n == len(rs) else f" ({len(rs) - n} never)")


def table_ablation(groups, out_dir):
    if "chisel" not in groups:
        print("table_ablation: no full CHISEL reference in the ablation inputs; "
              "run with --with-reference-chisel or pass the core results too")
    ref = groups.get("chisel")
    ref_storage = agg([r.get("storage_bytes_mean") for r in ref])[0] if ref else None
    ref_lat = agg([r.get("latency_mean_ms") for r in ref])[0] if ref else None
    phases = sorted({p for rs in groups.values() for r in rs for p in r.get("phase_breakdown", {})})
    header = (["Variant", "Storage/query (MB)", "Δ storage", "Mean lat. (ms)", "Δ lat.",
               "P95 lat. (ms)", "Reorgs", "Rewrite (s)", "Final layouts (GB)", "Cache hits (%)"]
              + [f"Lag {p}" for p in phases])
    rows = []
    for lab, rs in groups.items():
        sm, sci, _ = metric(rs, "storage_bytes_mean", MB)
        lm, lci, _ = metric(rs, "latency_mean_ms")
        ds = f"{100 * (sm * MB / ref_storage - 1):+.0f}%" if ref_storage and sm is not None and lab != "chisel" else "–"
        dl = f"{100 * (lm / ref_lat - 1):+.0f}%" if ref_lat and lm is not None and lab != "chisel" else "–"
        rows.append([NAMES.get(lab, lab), fmt(sm, sci, 1), ds, fmt(lm, lci, 0), dl,
                     fmt(*metric(rs, "latency_p95_ms")[:2], 0),
                     fmt(*metric(rs, "reorg_count")[:2], 1),
                     fmt(*metric(rs, "reorg_overhead_seconds_total")[:2], 0),
                     fmt(*metric(rs, "storage_layout_bytes", GB)[:2], 2),
                     fmt(*agg([100 * r.get("cache_hit_ratio", 0) for r in rs])[:2], 1)]
                    + [_lag_str(rs, p) for p in phases])
    write_table(out_dir, "table_ablation", header, rows,
                caption="Ablation of CHISEL components. Δ is relative to full CHISEL; lag is the "
                        "number of queries into a phase before storage reads per query halve.")
    _fig_ablation(groups, out_dir)


def _fig_ablation(groups, out_dir):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except Exception:
        print("matplotlib not available, skipping fig_ablation")
        return
    labs = list(groups)
    names = [NAMES.get(l, l).replace("CHISEL-", "") if l != "chisel" else "Full" for l in labs]
    s = [metric(groups[l], "storage_bytes_mean", MB) for l in labs]
    t = [metric(groups[l], "latency_mean_ms") for l in labs]
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.6))
    for ax, data, title in ((axes[0], s, "Storage read per query (MB)"),
                            (axes[1], t, "Mean query latency (ms)")):
        vals = [d[0] or 0 for d in data]
        errs = [d[1] or 0 for d in data]
        colors = ["#2a9d8f" if l == "chisel" else "#8d99ae" for l in labs]
        ax.bar(range(len(vals)), vals, yerr=errs, capsize=3, color=colors)
        ax.set_xticks(range(len(vals)))
        ax.set_xticklabels(names, rotation=35, ha="right", fontsize=8)
        ax.set_title(title, fontsize=10)
        ax.grid(axis="y", alpha=0.3)
        ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(os.path.join(out_dir, "fig_ablation.png"), dpi=200)
    fig.savefig(os.path.join(out_dir, "fig_ablation.pdf"))
    print("wrote fig_ablation")


def table_sweep(groups, out_dir):
    header = ["Cost model", "Parameter", "Value", "Storage/query (MB)", "Mean lat. (ms)", "Reorgs",
              "Rewrite (s)", "Final layouts (GB)", "Budget util."]
    rows = []
    for lab, rs in groups.items():
        r0 = rs[0]
        rows.append([r0.get("cost_model", "profiler"), r0.get("sweep_key", "-"), r0.get("sweep_value", "-"),
                     fmt(*metric(rs, "storage_bytes_mean", MB)[:2], 1),
                     fmt(*metric(rs, "latency_mean_ms")[:2], 0),
                     fmt(*metric(rs, "reorg_count")[:2], 1),
                     fmt(*metric(rs, "reorg_overhead_seconds_total")[:2], 0),
                     fmt(*metric(rs, "storage_layout_bytes", GB)[:2], 2),
                     fmt(*metric(rs, "budget_utilization")[:2], 2)])
    write_table(out_dir, "table_sweep", header, rows, tex=False)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", nargs="*", default=[], help="core result JSON(s), one per repeat")
    ap.add_argument("--ablation", nargs="*", default=[], help="ablation result JSON(s), one per repeat")
    ap.add_argument("--sweep", nargs="*", default=[], help="sweep result JSON(s)")
    ap.add_argument("--out", required=True)
    ap.add_argument("--spread", choices=["ci", "sd"], default="ci",
                    help="ci = 95%% confidence interval (3+ repeats); sd = standard deviation")
    args = ap.parse_args()
    global SPREAD
    SPREAD = args.spread
    os.makedirs(args.out, exist_ok=True)

    core_runs = load_many(args.results)
    if core_runs:
        core = [[r for r in run if not r.get("is_sweep") and not r.get("is_ablation")] for run in core_runs]
        g = group(core)
        table_main(g, args.out)
        table_phase(g, args.out)
        table_steady(core, args.out)
        table_cost(g, args.out)

    abl_runs = load_many(args.ablation)
    if abl_runs:
        runs = [[r for r in run if r.get("is_ablation") or (r["baseline"] == "chisel" and not r.get("is_sweep"))]
                for run in abl_runs]
        g = group(runs)
        if "chisel" not in g and core_runs:
            refs = [r for run in core_runs for r in run
                    if r["baseline"] == "chisel" and not r.get("is_sweep")][:len(abl_runs)]
            if refs:
                g = OrderedDict([("chisel", refs)] + list(g.items()))
        elif "chisel" in g:
            g.move_to_end("chisel", last=False)
        table_ablation(g, args.out)

    sweep_runs = load_many(args.sweep)
    if sweep_runs:
        table_sweep(group([[r for r in run if r.get("is_sweep")] for run in sweep_runs]), args.out)


if __name__ == "__main__":
    main()
