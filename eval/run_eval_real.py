#!/usr/bin/env python3
"""
Comprehensive evaluation harness for CHISEL vs. all baselines.

Implements the full experimental design described in the paper:
  - 6 core baselines: ingest_order, static_compaction, static_zorder,
    static_zorder_alt, pixels_style, chisel
  - 6 CHISEL ablations (--include-ablations): no_cache, no_adaptive_reorg,
    no_compaction, no_budget_mgr, no_smart_trigger, no_incremental
  - FAIR setup/rewrite cost for ALL baselines
  - Per-query timeline (phase, hot-col score, active layout, cache state,
    budget state, reorg event)
  - P50/P90/P95/P99/mean/min/max latency and scan I/O
  - Phase-level breakdown
  - Adaptation lag: NOT_ADAPTIVE for non-adaptive baselines (not zero)
  - Reorganization amortization: payback queries per reorg event
  - Budget sweep (--budget-sweep): 2/4/6/8/10/12 GiB by default
  - Storage accounting: separate original_dataset, layout, cache, overhead%
  - Result validation: automatic consistency checks (no silent fixups)
  - Reproducibility metadata saved alongside results

Examples:
  python eval/run_eval_real.py --dataset airline \\
      --raw-prefix raw/airline_n124 --zorder-column ArrDelay \\
      --output-dir eval/results/airline

  python eval/run_eval_real.py --dataset airline \\
      --raw-prefix raw/airline_n124 --include-ablations \\
      --output-dir eval/results/airline

  python eval/run_eval_real.py --dataset airline \\
      --raw-prefix raw/airline_n124 --budget-sweep \\
      --output-dir eval/results/airline
"""
import argparse
import csv
import dataclasses
import json
import logging
import os
import sys
import statistics
import time
import datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common.spark_session import build_spark_session
from common.s3_utils import ensure_bucket, prefix_exists, bucket_storage_report, prefix_size_bytes
from eval.workload import build_synthetic_workload, build_airline_workload
from eval.baselines_real import (
    BaselineRunner,
    IngestOrderRunner,
    StaticCompactionRunner,
    StaticZOrderRunner,
    StaticZOrderRunnerAlt,
    StaticOracleRunner,
    DeltaZOrderRunner,
    PixelsStyleRunner,
    ChiselRunner,
    ABLATION_RUNNERS,
    DEFAULT_ABLATIONS,
    NOT_ADAPTIVE,
)
from src.config import CONFIG

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

# Nested fields kept in JSON but excluded from flat CSV
NESTED_FIELDS = {
    "reorg_events", "adaptation_lag", "adaptation_lag_spark_bytes", "budget_snapshots",
    "reorg_overhead_events", "per_query_detail",
    "phase_breakdown", "reorg_amortization", "trigger_log",
    "validation_results", "storage_accounting", "served_from_breakdown",
    "overrides",
}

CORE_BASELINES = ["ingest_order", "static_compaction", "static_zorder",
                  "static_zorder_alt", "pixels_style", "chisel"]


# ---------------------------------------------------------------------------
# Statistics helpers
# ---------------------------------------------------------------------------

def percentile(values, pct):
    if not values:
        return 0.0
    s = sorted(values)
    k = max(0, min(len(s) - 1, int(round(pct / 100.0 * (len(s) - 1)))))
    return s[k]


# ---------------------------------------------------------------------------
# Adaptation lag
# ---------------------------------------------------------------------------

def compute_adaptation_lag(per_query, drop_threshold: float = 0.5, metric: str = "bytes_read"):
    """Queries elapsed into each phase before scan cost drops vs. first query.
    None = never adapted. NOT_ADAPTIVE = structurally cannot adapt.
    metric="storage_bytes_read" counts a cache hit as adapted (it reads
    nothing from storage); metric="bytes_read" (Spark input bytes) does not."""
    phases = {}
    for q in per_query:
        phases.setdefault(q["phase"], []).append(q.get(metric))

    lag = {}
    for phase, bytes_list in phases.items():
        if not bytes_list or bytes_list[0] in (None, 0):
            lag[phase] = None
            continue
        baseline_val = bytes_list[0]
        found = None
        for i, b in enumerate(bytes_list):
            if b is not None and b <= baseline_val * drop_threshold:
                found = i
                break
        lag[phase] = found
    return lag


# ---------------------------------------------------------------------------
# Payback / amortization (requirement 9)
# ---------------------------------------------------------------------------

def compute_amortization(reorg_events, per_query):
    """
    Compute payback analysis for each reorg event from ACTUAL subsequent
    workload data. Do not rely on previously generated estimates.
    """
    result = []
    for ev in reorg_events:
        if ev.get("failed") or ev.get("status") == "failed":
            continue
        rewrite_bytes = ev.get("bytes_written", ev.get("rewrite_bytes", ev.get("size_bytes", 0)))
        rewrite_cost_bytes = rewrite_bytes * 2   # read + write
        reorg_at = ev.get("query_index", 0)
        col = ev.get("column")

        key = "storage_bytes_read" if any(q.get("storage_bytes_read") is not None
                                          for q in per_query) else "bytes_read"
        # "Before" = what this column's queries cost when they had to go to
        # raw storage (cache hits are not the layout's baseline).
        pre = [q[key] for q in per_query
               if q.get("query_index", 0) < reorg_at
               and q.get("filter_column") == col
               and q.get("served_from", "raw") != "cache"
               and q.get(key) is not None]
        post = [q[key] for q in per_query
                if q.get("query_index", 0) >= reorg_at
                and q.get("filter_column") == col
                and q.get(key) is not None]

        if not pre or not post:
            result.append({
                "column": col,
                "reorg_at_query": reorg_at,
                "rewrite_cost_bytes": rewrite_cost_bytes,
                "avg_saving_per_query_bytes": None,
                "estimated_payback_queries": None,
                "empirical_payback_queries": None,
                "background_duration_s": ev.get("background_duration_s",
                                                  ev.get("rewrite_wall_time_s", 0)),
                "queries_during_reorg": ev.get("queries_during_reorg", 0),
                "pct_dataset_rewritten": ev.get("pct_dataset_rewritten", 100.0),
            })
            continue

        avg_before = statistics.mean(pre)
        avg_after = statistics.mean(post)
        saving_per_query = max(0.0, avg_before - avg_after)
        payback = int(rewrite_cost_bytes / saving_per_query) if saving_per_query > 0 else None
        net = saving_per_query * len(post) - rewrite_cost_bytes

        # Empirical payback: find query index where cumulative saving >= rewrite_cost
        empirical_payback = None
        cum_saving = 0.0
        for i, b in enumerate(post):
            cum_saving += max(0.0, avg_before - b)
            if cum_saving >= rewrite_cost_bytes:
                empirical_payback = i + 1
                break

        result.append({
            "column": col,
            "reorg_at_query": reorg_at,
            "rewrite_cost_bytes": rewrite_cost_bytes,
            "rewrite_wall_time_s": ev.get("background_duration_s",
                                           ev.get("rewrite_wall_time_s", 0)),
            "background_duration_s": ev.get("background_duration_s",
                                             ev.get("rewrite_wall_time_s", 0)),
            "queries_during_reorg": ev.get("queries_during_reorg", 0),
            "pct_dataset_rewritten": ev.get("pct_dataset_rewritten", 100.0),
            "avg_scan_before_bytes": avg_before,
            "avg_scan_after_bytes": avg_after,
            "avg_saving_per_query_bytes": saving_per_query,
            "cumulative_saving_bytes": saving_per_query * len(post),
            "estimated_payback_queries": payback,
            "empirical_payback_queries": empirical_payback,
            "net_benefit_bytes": net,
        })
    return result


# ---------------------------------------------------------------------------
# Storage accounting (requirement 10)
# ---------------------------------------------------------------------------

def compute_storage_accounting(runner, bucket, raw_prefix, original_dataset_bytes=None):
    """
    Return a dict with clearly separated storage components.
    storage_overhead = additional persistent storage / original dataset bytes * 100
    """
    if original_dataset_bytes is None:
        original_dataset_bytes = prefix_size_bytes(bucket, raw_prefix)

    layout_bytes = getattr(runner, "setup_bytes_written", 0)
    if hasattr(runner, "budget"):
        layout_bytes = runner.budget.layout_bytes_used
    elif hasattr(runner, "compact_prefix"):
        layout_bytes = prefix_size_bytes(bucket, runner.compact_prefix)
    elif hasattr(runner, "sorted_prefix"):
        layout_bytes = prefix_size_bytes(bucket, runner.sorted_prefix)

    cache_bytes = runner.cache_bytes_used() if hasattr(runner, "cache_bytes_used") else 0
    additional = layout_bytes + cache_bytes
    overhead_pct = (additional / original_dataset_bytes * 100) if original_dataset_bytes > 0 else 0.0

    return {
        "original_dataset_bytes": original_dataset_bytes,
        "primary_layout_bytes": original_dataset_bytes,   # ingest-order = original
        "secondary_layout_bytes": layout_bytes,
        "cache_bytes": cache_bytes,
        "additional_persistent_bytes": additional,
        "total_persistent_bytes": original_dataset_bytes + additional,
        "storage_overhead_pct": overhead_pct,
    }


# ---------------------------------------------------------------------------
# Result summarization
# ---------------------------------------------------------------------------

def summarize(runner, is_adaptive=None, dataset=None, raw_prefix=None,
              bucket=None, original_dataset_bytes=None) -> dict:
    """Comprehensive summary from actual measured data only."""
    if is_adaptive is None:
        is_adaptive = getattr(runner, "is_adaptive", False)

    latencies = [q["latency_ms"] for q in runner.per_query]
    bytes_nonnull = [q["bytes_read"] for q in runner.per_query if q.get("bytes_read") is not None]
    storage = [q["storage_bytes_read"] for q in runner.per_query if q.get("storage_bytes_read") is not None]
    gets = [q["storage_get_requests"] for q in runner.per_query if q.get("storage_get_requests") is not None]
    opens = [q["storage_open_ops"] for q in runner.per_query if q.get("storage_open_ops") is not None]
    files = [q["files_scanned"] for q in runner.per_query if q.get("files_scanned") is not None]
    planning = [q.get("planning_ms", 0.0) for q in runner.per_query]
    tasks = [q["num_tasks"] for q in runner.per_query if q.get("num_tasks") is not None]
    total_bytes = sum(bytes_nonnull)
    total_latency_s = sum(latencies) / 1000.0

    reorg_events_list = getattr(runner, "reorg_overhead_events", [])
    reorg_overhead_s = sum(e["wall_seconds"] for e in reorg_events_list)
    reorg_bytes_written = sum(e["bytes_written"] for e in reorg_events_list)
    reorg_count = len([e for e in getattr(runner, "reorg_events", []) if not e.get("failed")])
    reorg_failed = len([e for e in getattr(runner, "reorg_events", []) if e.get("failed")])

    cache_bytes = runner.cache_bytes_used() if hasattr(runner, "cache_bytes_used") else 0
    layout_bytes = runner.storage_overhead_bytes()
    budget_obj = getattr(runner, "budget", None)
    budget_max = budget_obj.max_budget if budget_obj is not None else None

    setup_wall_s = getattr(runner, "setup_wall_time_s", 0.0)
    setup_bytes = getattr(runner, "setup_bytes_written", 0)
    total_rewrite_s = setup_wall_s + reorg_overhead_s
    total_rewrite_bytes = setup_bytes + reorg_bytes_written

    cache_hits = getattr(runner, "_cache_hits", 0)
    cache_misses = getattr(runner, "_cache_misses", 0)
    total_q = cache_hits + cache_misses
    hit_ratio = cache_hits / total_q if total_q > 0 else 0.0

    # Adaptation lag
    lag_metric = "storage_bytes_read" if storage else "bytes_read"
    if not is_adaptive:
        adaptation_lag = {
            phase: NOT_ADAPTIVE
            for phase in set(q["phase"] for q in runner.per_query)
        }
        adaptation_lag_spark = dict(adaptation_lag)
    else:
        adaptation_lag = compute_adaptation_lag(runner.per_query, metric=lag_metric)
        adaptation_lag_spark = compute_adaptation_lag(runner.per_query, metric="bytes_read")

    # Amortization (recomputed from raw event data — requirement 9)
    reorg_amortization = []
    if is_adaptive and getattr(runner, "reorg_events", []):
        reorg_amortization = compute_amortization(runner.reorg_events, runner.per_query)

    # Per-phase breakdown
    phase_breakdown = {}
    for q in runner.per_query:
        p = q["phase"]
        phase_breakdown.setdefault(p, {"latencies": [], "bytes": [], "storage": []})
        phase_breakdown[p]["latencies"].append(q["latency_ms"])
        if q.get("bytes_read") is not None:
            phase_breakdown[p]["bytes"].append(q["bytes_read"])
        if q.get("storage_bytes_read") is not None:
            phase_breakdown[p]["storage"].append(q["storage_bytes_read"])
    phase_summary = {}
    for p, data in phase_breakdown.items():
        lat = data["latencies"]
        byt = data["bytes"]
        phase_summary[p] = {
            "latency_p50_ms": statistics.median(lat) if lat else 0,
            "latency_p90_ms": percentile(lat, 90),
            "latency_p95_ms": percentile(lat, 95),
            "latency_p99_ms": percentile(lat, 99),
            "latency_mean_ms": statistics.mean(lat) if lat else 0,
            "scan_bytes_p50": statistics.median(byt) if byt else 0,
            "scan_bytes_p95": percentile(byt, 95),
            "scan_bytes_mean": statistics.mean(byt) if byt else 0,
            "storage_bytes_mean": statistics.mean(data["storage"]) if data["storage"] else None,
            "storage_bytes_p50": statistics.median(data["storage"]) if data["storage"] else None,
        }

    # Per-source breakdown (raw / compacted / layout / cache)
    served = {}
    for q in runner.per_query:
        src = q.get("served_from", "raw")
        d = served.setdefault(src, {"count": 0, "lat": [], "storage": [], "spark": []})
        d["count"] += 1
        d["lat"].append(q["latency_ms"])
        if q.get("storage_bytes_read") is not None:
            d["storage"].append(q["storage_bytes_read"])
        if q.get("bytes_read") is not None:
            d["spark"].append(q["bytes_read"])
    served_from_breakdown = {
        src: {
            "count": d["count"],
            "latency_mean_ms": statistics.mean(d["lat"]),
            "latency_p50_ms": statistics.median(d["lat"]),
            "latency_p95_ms": percentile(d["lat"], 95),
            "storage_bytes_mean": statistics.mean(d["storage"]) if d["storage"] else None,
            "scan_bytes_mean": statistics.mean(d["spark"]) if d["spark"] else None,
        }
        for src, d in served.items()
    }

    # Storage accounting
    storage_acct = {}
    if bucket and raw_prefix:
        try:
            storage_acct = compute_storage_accounting(runner, bucket, raw_prefix, original_dataset_bytes)
        except Exception as e:
            logger.warning(f"Storage accounting failed for {runner.name}: {e}")

    # Reorg async overlap stats
    queries_overlap_total = sum(
        e.get("queries_during_reorg", 0)
        for e in getattr(runner, "reorg_events", [])
        if not e.get("failed")
    )

    summary = {
        "baseline": runner.name,
        "is_adaptive": is_adaptive,
        "num_queries": len(runner.per_query),
        # ---- Latency ----
        "latency_p50_ms": statistics.median(latencies) if latencies else 0.0,
        "latency_p90_ms": percentile(latencies, 90),
        "latency_p95_ms": percentile(latencies, 95),
        "latency_p99_ms": percentile(latencies, 99),
        "latency_mean_ms": statistics.mean(latencies) if latencies else 0.0,
        "latency_min_ms": min(latencies) if latencies else 0.0,
        "latency_max_ms": max(latencies) if latencies else 0.0,
        "latency_std_ms": statistics.stdev(latencies) if len(latencies) > 1 else 0.0,
        # Query latency only (excludes in-query cache materialisation)
        "query_latency_p50_ms": percentile(
            [q.get("query_latency_ms", q["latency_ms"]) for q in runner.per_query], 50),
        "query_latency_p95_ms": percentile(
            [q.get("query_latency_ms", q["latency_ms"]) for q in runner.per_query], 95),
        # ---- Scan I/O ----
        "scan_bytes_p50": statistics.median(bytes_nonnull) if bytes_nonnull else 0,
        "scan_bytes_p90": percentile(bytes_nonnull, 90),
        "scan_bytes_p95": percentile(bytes_nonnull, 95),
        "scan_bytes_p99": percentile(bytes_nonnull, 99),
        "scan_bytes_mean": statistics.mean(bytes_nonnull) if bytes_nonnull else 0,
        "scan_bytes_min": min(bytes_nonnull) if bytes_nonnull else 0,
        "scan_bytes_max": max(bytes_nonnull) if bytes_nonnull else 0,
        "scan_bytes_std": statistics.stdev(bytes_nonnull) if len(bytes_nonnull) > 1 else 0.0,
        "scan_bytes_total": total_bytes,
        # ---- Tasks / bandwidth ----
        # ---- Storage-side I/O, measured from the S3A connector ----
        # (excludes in-memory cache scans, which Spark's inputBytes includes)
        "storage_bytes_total": sum(storage) if storage else None,
        "storage_bytes_mean": statistics.mean(storage) if storage else None,
        "storage_bytes_p50": statistics.median(storage) if storage else None,
        "storage_bytes_p95": percentile(storage, 95) if storage else None,
        "storage_get_requests_mean": statistics.mean(gets) if gets else None,
        "storage_get_requests_total": sum(gets) if gets else None,
        "storage_open_ops_mean": statistics.mean(opens) if opens else None,
        "files_scanned_mean": statistics.mean(files) if files else None,
        "planning_ms_mean": statistics.mean(planning) if planning else 0.0,
        "zone_map_build_s": getattr(getattr(runner, "zone_maps", None), "build_seconds_total", 0.0),
        "file_skipping": getattr(runner, "file_skipping", None),
        "setup_storage_bytes_read": getattr(runner, "setup_storage_bytes_read", 0),
        "setup_reused": getattr(runner, "setup_reused", False),
        "reorg_storage_bytes_read_total": sum(
            e.get("bytes_read", 0) or 0 for e in getattr(runner, "reorg_events", [])
            if e.get("status") == "completed"),
        "cache_fill_storage_bytes": getattr(runner, "_cache_fill_storage_bytes", 0),
        "concurrent_reorg_queries": sum(1 for q in runner.per_query if q.get("concurrent_reorg")),
        "read_tasks_mean": statistics.mean(tasks) if tasks else 0,
        "read_tasks_total": sum(tasks),
        "effective_bandwidth_mb_s": (total_bytes / 1e6) / total_latency_s if total_latency_s > 0 else 0.0,
        # ---- Storage (separated, requirement 10) ----
        "storage_layout_bytes": layout_bytes,
        "storage_cache_bytes": cache_bytes,
        "storage_overhead_bytes": layout_bytes,      # backward compat
        "cache_bytes_used": cache_bytes,
        "budget_max_bytes": budget_max,
        "budget_utilization": ((layout_bytes + cache_bytes) / budget_max) if budget_max else None,
        # ---- Rewrite overhead (FAIR for all baselines) ----
        "setup_wall_time_s": setup_wall_s,
        "setup_bytes_written": setup_bytes,
        "reorg_overhead_seconds_total": reorg_overhead_s,
        "reorg_bytes_written_total": reorg_bytes_written,
        "reorg_count": reorg_count,
        "reorg_failed_count": reorg_failed,
        "total_rewrite_overhead_s": total_rewrite_s,
        "total_rewrite_bytes": total_rewrite_bytes,
        # Async overlap (requirement 1)
        "reorg_queries_overlap_total": queries_overlap_total,
        # ---- Cache metrics ----
        "cache_hits": cache_hits,
        "cache_misses": cache_misses,
        "cache_hit_ratio": hit_ratio,
        "cache_materialization_time_s": getattr(runner, "_cache_materialization_time_s", 0.0),
        "cache_materialization_bytes": getattr(runner, "_cache_materialization_bytes", 0),
        # ---- Nested (excluded from CSV) ----
        "reorg_overhead_events": reorg_events_list,
        "reorg_events": getattr(runner, "reorg_events", []),
        "reorg_amortization": reorg_amortization,
        "adaptation_lag": adaptation_lag,
        "adaptation_lag_metric": lag_metric,
        "adaptation_lag_spark_bytes": adaptation_lag_spark,
        "served_from_breakdown": served_from_breakdown,
        "budget_snapshots": getattr(runner, "budget_snapshots", []),
        "phase_breakdown": phase_summary,
        "per_query_detail": runner.per_query,
        "trigger_log": getattr(runner, "get_trigger_log", lambda: [])(),
        "storage_accounting": storage_acct,
    }
    if dataset:
        summary["dataset"] = dataset
    if raw_prefix:
        summary["raw_prefix"] = raw_prefix
    return summary


# ---------------------------------------------------------------------------
# Result validation (requirement 14)
# ---------------------------------------------------------------------------

def validate_results(results) -> list:
    """
    Validate consistency of all result dicts.
    Returns a list of (baseline, warning_message) tuples.
    Prints warnings immediately; does NOT silently fix values.
    """
    warnings = []

    for r in results:
        name = r.get("baseline", "?")
        budget_max = r.get("budget_max_bytes")

        # P50 <= P95 <= P99
        p50 = r.get("latency_p50_ms", 0)
        p95 = r.get("latency_p95_ms", 0)
        p99 = r.get("latency_p99_ms", 0)
        if not (p50 <= p95 <= p99):
            msg = f"{name}: latency percentiles out of order P50={p50} P95={p95} P99={p99}"
            warnings.append((name, msg))
            logger.warning(f"[VALIDATION] {msg}")

        # cache_hits + cache_misses should equal num_queries for adaptive systems
        hits = r.get("cache_hits", 0)
        misses = r.get("cache_misses", 0)
        nq = r.get("num_queries", 0)
        if (hits + misses) not in (0, nq):
            msg = f"{name}: cache_hits({hits})+misses({misses})={hits+misses} != num_queries({nq})"
            warnings.append((name, msg))
            logger.warning(f"[VALIDATION] {msg}")

        # Budget never exceeded
        layout = r.get("storage_layout_bytes", 0)
        cache = r.get("storage_cache_bytes", 0)
        if budget_max is not None and layout + cache > budget_max * 1.01:  # 1% tolerance
            msg = (f"{name}: budget EXCEEDED layout+cache={layout+cache} > max={budget_max} "
                   f"(+{layout+cache-budget_max} bytes)")
            warnings.append((name, msg))
            logger.warning(f"[VALIDATION] {msg}")

        # No negative values
        for field in ["scan_bytes_p50", "scan_bytes_mean", "latency_p50_ms", "latency_mean_ms",
                      "cache_hit_ratio", "storage_layout_bytes", "storage_cache_bytes"]:
            val = r.get(field, 0)
            if val is not None and val < 0:
                msg = f"{name}: negative value for {field}={val}"
                warnings.append((name, msg))
                logger.warning(f"[VALIDATION] {msg}")

        # Reorg event totals consistency
        reorg_events = r.get("reorg_events", [])
        overhead_events = r.get("reorg_overhead_events", [])
        total_reorg_bytes = sum(e.get("bytes_written", 0) for e in reorg_events
                                if not e.get("failed"))
        total_overhead_bytes = sum(e.get("bytes_written", 0) for e in overhead_events)
        r_total = r.get("reorg_bytes_written_total", 0)
        if r_total > 0 and abs(total_overhead_bytes - r_total) > 1024:
            msg = (f"{name}: reorg_bytes_written_total={r_total} != "
                   f"sum(overhead_events)={total_overhead_bytes}")
            warnings.append((name, msg))
            logger.warning(f"[VALIDATION] {msg}")

        # Storage accounting internal consistency
        acct = r.get("storage_accounting", {})
        if acct:
            orig = acct.get("original_dataset_bytes", 0)
            additional = acct.get("additional_persistent_bytes", 0)
            total = acct.get("total_persistent_bytes", 0)
            if orig > 0 and abs((orig + additional) - total) > 1024:
                msg = (f"{name}: storage_accounting inconsistent: "
                       f"orig({orig})+additional({additional})={orig+additional} != total({total})")
                warnings.append((name, msg))
                logger.warning(f"[VALIDATION] {msg}")

        # Adaptation lag must come from actual data (not manually set)
        adapt = r.get("adaptation_lag", {})
        if r.get("is_adaptive") and adapt:
            for phase, lag in adapt.items():
                if lag is not None and lag != NOT_ADAPTIVE and lag < 0:
                    msg = f"{name}: negative adaptation_lag for {phase}: {lag}"
                    warnings.append((name, msg))
                    logger.warning(f"[VALIDATION] {msg}")

    return warnings


# ---------------------------------------------------------------------------
# Runner orchestration
# ---------------------------------------------------------------------------

def run_runner(runner_cls, extra_kwargs, spark, bucket, raw_prefix, work_prefix,
               workload, settle_seconds, label=None, original_dataset_bytes=None,
               warmup_queries=0):
    logger.info(f"=== Running: {runner_cls.name} {extra_kwargs.get('overrides') or ''} ===")
    runner = runner_cls(spark, bucket, raw_prefix, work_prefix, **extra_kwargs)
    runner.setup()
    if warmup_queries > 0:
        t_w = time.perf_counter()
        runner.warmup(workload[:warmup_queries])
        logger.info(f"{runner_cls.name}: {warmup_queries} unmeasured warm-up queries "
                    f"in {time.perf_counter() - t_w:.1f}s")
    runner.start_metrics_batch()
    t0 = time.perf_counter()
    for query in workload:
        record = runner.run_query(query)
        runner.on_query_complete(query, record)
    loop_s = time.perf_counter() - t0
    logger.info(f"{runner_cls.name}: {len(workload)} queries in {loop_s:.1f}s")
    runner.finalize_metrics(settle_seconds=settle_seconds)
    summary = summarize(
        runner,
        is_adaptive=getattr(runner_cls, "is_adaptive", False),
        bucket=bucket,
        raw_prefix=raw_prefix,
        original_dataset_bytes=original_dataset_bytes,
    )
    summary["query_loop_wall_s"] = loop_s
    if label:
        summary["run_label"] = label
    if extra_kwargs.get("overrides"):
        summary["overrides"] = extra_kwargs["overrides"]
    runner.teardown()
    del runner
    release_spark_temp(spark, label=runner_cls.name)
    return summary


def _dir_bytes(path: str) -> int:
    total = 0
    for root, _, files in os.walk(path):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(root, name))
            except OSError:
                pass
    return total


def release_spark_temp(spark, label: str = ""):
    """Free the shuffle/spill files the runner's rewrites left in
    spark.local.dir. Spark deletes a shuffle's files only once its JVM
    objects are garbage-collected (or at process exit), so many rewrites in
    one process used to pile up ~4 GB of temp files each (this is what made
    earlier runs reach ~200 GB). Logs temp and MinIO usage after every runner."""
    import gc
    try:
        spark.catalog.clearCache()
    except Exception:
        pass
    gc.collect()                       # drop Python-side Py4J references first
    try:
        spark.sparkContext._jvm.System.gc()
        time.sleep(3)                  # ContextCleaner deletes asynchronously
        spark.sparkContext._jvm.System.gc()
        time.sleep(2)
    except Exception as e:
        logger.warning(f"JVM GC request failed: {e}")
    temp = 0
    try:
        local_dirs = spark.conf.get("spark.local.dir", "/tmp") or "/tmp"
        for d in local_dirs.split(","):
            if os.path.isdir(d):
                for entry in os.listdir(d):
                    if entry.startswith(("blockmgr-", "spark-")):
                        temp += _dir_bytes(os.path.join(d, entry))
    except Exception as e:
        logger.warning(f"Could not measure Spark temp dir: {e}")
    try:
        minio = bucket_storage_report(os.getenv("CHISEL_BUCKET", "chisel"))["_total_bytes"]
    except Exception:
        minio = -1
    logger.info(f"=== DISK after {label}: Spark temp {temp / 1e9:.1f} GB, "
                f"MinIO bucket {minio / 1e9:.1f} GB ===")


def _parse_bytes(s: str) -> int:
    s = s.strip().upper()
    if s.endswith("G"):
        return int(float(s[:-1]) * 1024 ** 3)
    if s.endswith("M"):
        return int(float(s[:-1]) * 1024 ** 2)
    return int(float(s))


def _parse_sweep(spec: str):
    """'projected_future_queries=5,10,20' -> ('projected_future_queries', [5, 10, 20]),
    typed after the ChiselConfig field."""
    key, _, values = spec.partition("=")
    key = key.strip()
    fields = {f.name: f for f in dataclasses.fields(CONFIG)}
    if key not in fields:
        raise SystemExit(f"--sweep: unknown ChiselConfig field '{key}'. "
                         f"Choose from: {', '.join(sorted(fields))}")
    current = getattr(CONFIG, key)
    out = []
    for v in values.split(","):
        v = v.strip()
        if isinstance(current, bool):
            out.append(v.lower() in ("1", "true", "yes"))
        elif isinstance(current, int):
            out.append(_parse_bytes(v) if key.endswith("_bytes") else int(v))
        elif isinstance(current, float):
            out.append(float(v))
        else:
            out.append(v)
    return key, out


def _write_outputs(results, output_dir, results_name, run_meta):
    os.makedirs(output_dir, exist_ok=True)
    # Validate each result on its own: several entries (sweep points) share
    # the baseline name "chisel", so attaching warnings by name was wrong.
    validation_warnings = []
    for r in results:
        own = validate_results([r])
        if own:
            r["validation_results"] = [m for _, m in own]
        validation_warnings.extend(own)
    if validation_warnings:
        logger.warning(f"=== {len(validation_warnings)} VALIDATION WARNINGS ===")
        for name, msg in validation_warnings:
            logger.warning(f"  [{name}] {msg}")
    else:
        logger.info("=== All validation checks passed ===")

    out_json = os.path.join(output_dir, f"{results_name}.json")
    with open(out_json, "w") as f:
        json.dump(results, f, indent=2, default=str)
    logger.info(f"Wrote {out_json}")

    flat_keys = []
    for r in results:
        for k in r.keys():
            if k not in NESTED_FIELDS and k not in flat_keys:
                flat_keys.append(k)
    out_csv = os.path.join(output_dir, f"{results_name}.csv")
    with open(out_csv, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=flat_keys)
        writer.writeheader()
        for r in results:
            writer.writerow({k: r.get(k) for k in flat_keys})
    logger.info(f"Wrote {out_csv}")

    with open(os.path.join(output_dir, f"{results_name}_run_metadata.json"), "w") as f:
        json.dump(run_meta, f, indent=2, default=str)
    with open(os.path.join(output_dir, f"{results_name}_validation_warnings.json"), "w") as f:
        json.dump([{"baseline": n, "warning": m} for n, m in validation_warnings], f, indent=2)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", default="chisel")
    parser.add_argument("--dataset", choices=["synthetic", "airline"], default="synthetic")
    parser.add_argument("--raw-prefix", default=None)
    parser.add_argument("--work-prefix", default="work")
    parser.add_argument("--zorder-column", default=None)
    parser.add_argument("--zorder-alt-column", default=None)
    parser.add_argument("--queries-per-phase", type=int, default=250)
    parser.add_argument("--three-phase", action="store_true", default=True)
    parser.add_argument("--no-three-phase", dest="three_phase", action="store_false")
    parser.add_argument("--workload", choices=["shift", "agg", "mixed", "mixed_agg"], default="shift",
                        help="airline only: shift (COUNT, one hot column per phase), agg (same + "
                             "payload aggregates), mixed (two interleaved hot columns per phase)")
    parser.add_argument("--seed", type=int, default=None,
                        help="Workload seed; implies --jitter (seeded random window starts)")
    parser.add_argument("--jitter", action="store_true",
                        help="Seeded random window starts instead of the deterministic walk")
    parser.add_argument("--warmup-queries", type=int, default=2,
                        help="Unmeasured warm-up queries per runner on the raw path (0 = off)")
    parser.add_argument("--settle-seconds", type=float, default=1.0)
    parser.add_argument("--output-dir", default="eval/results")
    parser.add_argument("--results-name", default=None,
                        help="Output file stem (default: eval_results_real for core runs, "
                             "ablation_results / sweep_results otherwise)")
    parser.add_argument("--run-label", default=None)
    parser.add_argument("--baselines", default=",".join(CORE_BASELINES),
                        help=f"Comma list of core baselines to run (default: all of {CORE_BASELINES})")
    parser.add_argument("--skip-core", action="store_true",
                        help="Run no core baseline (e.g. ablation- or sweep-only invocations)")
    parser.add_argument("--include-delta-zorder", action="store_true",
                        help="Also run delta_zorder: a Delta Lake 3.2.0 table Z-ordered once on all "
                             "workload filter columns (or list delta_zorder in --baselines)")
    parser.add_argument("--include-oracle", action="store_true",
                        help="Also run static_oracle: one sorted copy per workload filter column")
    parser.add_argument("--include-ablations", action="store_true",
                        help=f"Run CHISEL ablations (default set: {DEFAULT_ABLATIONS})")
    parser.add_argument("--ablations", default=None,
                        help=f"Comma list of ablations to run; any of {sorted(ABLATION_RUNNERS)}")
    parser.add_argument("--with-reference-chisel", action="store_true",
                        help="With --skip-core, still run full CHISEL once so ablations and the "
                             "reference share the same session and conditions")
    parser.add_argument("--budget-sweep", action="store_true",
                        help="Run CHISEL at multiple budget levels (2/4/6/8/10/12 GiB)")
    parser.add_argument("--budget-sweep-values", default=None,
                        help="Comma-sep budget bytes: 2G,4G,6G,8G,10G,12G")
    parser.add_argument("--sweep", action="append", default=[],
                        help="Sweep a ChiselConfig field for full CHISEL, e.g. "
                             "--sweep projected_future_queries=5,10,20,40,80 "
                             "--sweep decay_factor=0.7,0.8,0.9,0.95. Repeatable.")
    parser.add_argument("--reuse-static-layouts", action="store_true",
                        help="Reuse compacted/sorted static copies built earlier by the same "
                             "writer (their recorded build cost is reported)")
    args = parser.parse_args()

    os.makedirs(args.output_dir, exist_ok=True)
    BaselineRunner.reuse_static_layouts = args.reuse_static_layouts
    jitter = args.jitter or args.seed is not None

    cfg = dataclasses.asdict(CONFIG)
    for secret in ("s3_access_key", "s3_secret_key"):
        cfg.pop(secret, None)
    run_meta = {
        "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "dataset": args.dataset,
        "workload": args.workload,
        "seed": args.seed,
        "jitter": jitter,
        "queries_per_phase": args.queries_per_phase,
        "three_phase": args.three_phase,
        "warmup_queries": args.warmup_queries,
        "settle_seconds": args.settle_seconds,
        "argv": sys.argv[1:],
        "chisel_config": cfg,
    }

    if args.dataset == "airline":
        raw_prefix = args.raw_prefix or "raw/airline_n124"
        zorder_col = args.zorder_column or "ArrDelay"
        zorder_alt = args.zorder_alt_column or "DepDelay"
        workload = build_airline_workload(args.queries_per_phase, three_phase=args.three_phase,
                                          kind=args.workload, seed=args.seed, jitter=jitter)
    else:
        raw_prefix = args.raw_prefix or "raw/ingest_order"
        zorder_col = args.zorder_column or "hot_a"
        zorder_alt = args.zorder_alt_column or "hot_b"
        workload = build_synthetic_workload(args.queries_per_phase, three_phase=args.three_phase,
                                            seed=args.seed, jitter=jitter)

    run_meta["raw_prefix"] = raw_prefix
    run_meta["zorder_column"] = zorder_col
    run_meta["zorder_alt_column"] = zorder_alt
    run_meta["workload_length"] = len(workload)

    wanted_baselines = [b.strip() for b in args.baselines.split(",") if b.strip()]
    if args.include_delta_zorder or (not args.skip_core and "delta_zorder" in wanted_baselines):
        # Must be set before the session exists: it adds the Delta jar and extensions.
        os.environ["CHISEL_ENABLE_DELTA"] = "true"
    run_meta["delta_enabled"] = os.environ.get("CHISEL_ENABLE_DELTA") == "true"
    spark = build_spark_session("chisel-real-eval")
    ensure_bucket(args.bucket)

    if not prefix_exists(args.bucket, raw_prefix):
        logger.error(
            f"No data at s3a://{args.bucket}/{raw_prefix}. "
            f"Run data_gen/generate_dataset.py or data_gen/load_airline_dataset.py first."
        )
        sys.exit(1)

    original_dataset_bytes = prefix_size_bytes(args.bucket, raw_prefix)
    run_meta["original_dataset_bytes"] = original_dataset_bytes
    logger.info(f"Original dataset: {original_dataset_bytes / 1e9:.2f} GB at {raw_prefix}")

    def _run(cls, kwargs, label=None):
        s = run_runner(
            cls, kwargs, spark, args.bucket, raw_prefix, args.work_prefix, workload,
            args.settle_seconds, label=label or args.run_label,
            original_dataset_bytes=original_dataset_bytes,
            warmup_queries=args.warmup_queries,
        )
        s["dataset"] = args.dataset
        s["raw_prefix"] = raw_prefix
        s["workload"] = args.workload
        s["seed"] = args.seed
        logger.info(json.dumps({k: v for k, v in s.items() if k not in NESTED_FIELDS},
                               indent=2, default=str))
        return s

    core_table = {
        "ingest_order": (IngestOrderRunner, {}),
        "static_compaction": (StaticCompactionRunner, {}),
        "static_zorder": (StaticZOrderRunner, {"zorder_column": zorder_col}),
        "static_zorder_alt": (StaticZOrderRunnerAlt, {"zorder_column": zorder_alt}),
        "pixels_style": (PixelsStyleRunner, {}),
        "chisel": (ChiselRunner, {}),
        "delta_zorder": (DeltaZOrderRunner,
                         {"columns": list(dict.fromkeys(q.filter_column for q in workload))}),
    }

    results = []
    if not args.skip_core:
        wanted = [b.strip() for b in args.baselines.split(",") if b.strip()]
        unknown = [b for b in wanted if b not in core_table]
        if unknown:
            raise SystemExit(f"--baselines: unknown {unknown}; choose from {list(core_table)}")
        for name in wanted:
            cls, kw = core_table[name]
            results.append(_run(cls, kw))

    if args.include_delta_zorder and not (not args.skip_core and "delta_zorder" in wanted_baselines):
        cols = list(dict.fromkeys(q.filter_column for q in workload))
        results.append(_run(DeltaZOrderRunner, {"columns": cols}))

    if args.include_oracle:
        cols = list(dict.fromkeys(q.filter_column for q in workload))
        results.append(_run(StaticOracleRunner, {"columns": cols}))

    ablations = []
    if args.ablations:
        ablations = [a.strip() for a in args.ablations.split(",") if a.strip()]
    elif args.include_ablations:
        ablations = list(DEFAULT_ABLATIONS)
    unknown = [a for a in ablations if a not in ABLATION_RUNNERS]
    if unknown:
        raise SystemExit(f"--ablations: unknown {unknown}; choose from {sorted(ABLATION_RUNNERS)}")
    if ablations and args.skip_core and args.with_reference_chisel:
        results.append(_run(ChiselRunner, {}))
    for name in ablations:
        s = _run(ABLATION_RUNNERS[name], {})
        s["is_ablation"] = True
        results.append(s)

    sweeps = [_parse_sweep(spec) for spec in args.sweep]
    if args.budget_sweep:
        GiB = 1024 ** 3
        values = ([_parse_bytes(x) for x in args.budget_sweep_values.split(",")]
                  if args.budget_sweep_values else [2 * GiB, 4 * GiB, 6 * GiB, 8 * GiB, 10 * GiB, 12 * GiB])
        sweeps.append(("budget_bytes", values))

    sweep_results = []
    for key, values in sweeps:
        for v in values:
            label = f"{args.run_label}:sweep_{key}={v}" if args.run_label else f"sweep_{key}={v}"
            s = _run(ChiselRunner, {"overrides": {key: v}}, label=label)
            s["is_sweep"] = True
            s["sweep_key"] = key
            s["sweep_value"] = v
            s["cost_model"] = CONFIG.cost_model
            if key == "budget_bytes":   # backward compat with plot/table scripts
                s["is_budget_sweep"] = True
                s["budget_sweep_bytes"] = v
            sweep_results.append(s)
            results.append(s)
    if any(k == "budget_bytes" for k, _ in sweeps):
        with open(os.path.join(args.output_dir, "budget_sweep_results.json"), "w") as f:
            json.dump([s for s in sweep_results if s["sweep_key"] == "budget_bytes"], f,
                      indent=2, default=str)

    if not results:
        raise SystemExit("Nothing to run: check --baselines / --skip-core / --ablations / --sweep")

    results_name = args.results_name or (
        "eval_results_real" if not args.skip_core
        else ("ablation_results" if ablations else "sweep_results")
    )
    _write_outputs(results, args.output_dir, results_name, run_meta)

    report = bucket_storage_report(args.bucket)
    logger.info(
        f"=== Storage after run: {report['_total_bytes'] / 1e9:.2f} GB total "
        f"(raw={report.get('raw/', 0) / 1e9:.2f} GB, "
        f"work={report.get('work/', 0) / 1e9:.2f} GB) ===\n"
        f"Run 'python eval/cleanup.py --report-only' anytime to check. "
        f"'python eval/cleanup.py --clean work' to free the extra copies."
    )
    spark.stop()


if __name__ == "__main__":
    main()
