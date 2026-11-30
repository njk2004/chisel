"""
Enhanced utility / payback scoring for CHISEL's reorganization trigger.

Decision policy (requirement 3):
  Reorganize ONLY when:
    expected_future_benefit > reorganization_cost + opportunity_cost_of_cache

This module computes:
  cache_utility   = expected_future_cache_savings  / cache_bytes
  layout_utility  = expected_future_layout_savings / (layout_bytes + amortized_reorg_cost)

Both utilities are expressed in bytes-saved / bytes-stored so they are directly
comparable. The higher-utility option wins for a given budget slot.

Trigger thresholds (all configurable):
  - min_confidence      : fraction of queries that must hit the hot column
  - min_io_saving_bytes : minimum per-query I/O saving in bytes
  - min_query_frequency : minimum raw score (absolute hit count)
  - max_payback_queries : maximum acceptable payback period
  - min_utility_ratio   : layout_utility must exceed cache_utility by this factor
                          to prefer a layout over keeping the cache
"""
import logging
from dataclasses import dataclass
from typing import Optional, Tuple

logger = logging.getLogger(__name__)


@dataclass
class SmartTriggerConfig:
    # Gate thresholds
    min_confidence: float = 0.20          # fraction of queries on this column
    min_query_frequency: float = 2.0       # raw score
    min_io_saving_bytes: int = 1024 * 1024 # 1 MB per query minimum saving
    max_payback_queries: int = 500         # reorg must pay back within this many queries
    # Utility comparison
    min_utility_ratio: float = 1.0         # layout_utility / cache_utility to prefer layout
    # Hysteresis: don't switch cache→layout if layout_utility is only marginally better
    hysteresis_factor: float = 1.2        # layout must be >= 1.2× cache utility to win
    # Incremental reorg preference
    prefer_incremental: bool = True        # prefer partial rewrite if possible


@dataclass
class UtilityScore:
    cache_utility: float
    layout_utility: float
    expected_cache_savings_bytes: float
    expected_layout_savings_bytes: float
    amortized_reorg_cost_bytes: float
    payback_queries: Optional[int]
    preferred_action: str      # "cache" | "layout" | "neither"
    reason: str


def compute_utility(
    *,
    # Profiler state
    confidence: float,
    query_score: float,
    per_query_current_io: int,
    per_query_after_io: int,
    # Sizes
    raw_bytes: int,
    cache_bytes: int,
    layout_bytes: int,
    # Costs
    rewrite_cost_bytes: int,         # read + write cost of producing layout
    cache_materialization_bytes: int,
    # Future workload estimate
    projected_queries: int,
    # Existing cache utility score (from CacheEntry.benefit_score / size if present)
    existing_cache_benefit_per_byte: float = 0.0,
    # Config
    config: Optional[SmartTriggerConfig] = None,
) -> UtilityScore:
    """Compute utility scores for 'cache this column' vs. 'build a sorted layout'."""
    cfg = config or SmartTriggerConfig()

    per_query_saving = max(0, per_query_current_io - per_query_after_io)
    total_savings = per_query_saving * projected_queries

    # Cache utility: savings if we skip full scans from Spark memory
    # Use per_query_current_io as the saving (full scan avoided if column is cached)
    cache_saving_per_query = per_query_current_io
    cache_total_savings = cache_saving_per_query * projected_queries
    cache_util = cache_total_savings / max(1, cache_materialization_bytes) if cache_materialization_bytes else 0.0

    # Layout utility: amortize rewrite cost over projected queries
    amortized_reorg = rewrite_cost_bytes / max(1, projected_queries)
    layout_cost_bytes = max(1, layout_bytes + amortized_reorg)
    layout_util = total_savings / layout_cost_bytes

    # Payback
    if per_query_saving > 0:
        payback = int(rewrite_cost_bytes / per_query_saving)
    else:
        payback = None

    # Decision
    if cache_bytes == 0 and layout_bytes == 0:
        if cache_util > layout_util:
            action, reason = "cache", "no existing objects; cache has higher utility"
        else:
            action, reason = "layout", "no existing objects; layout has higher utility"
    elif layout_util >= cache_util * cfg.hysteresis_factor:
        action = "layout"
        reason = f"layout_utility ({layout_util:.4f}) >= {cfg.hysteresis_factor}× cache_utility ({cache_util:.4f})"
    elif cache_util > 0:
        action = "cache"
        reason = f"cache_utility ({cache_util:.4f}) > layout_utility ({layout_util:.4f}) or hysteresis gap not met"
    else:
        action = "neither"
        reason = "both utilities are zero (no expected benefit)"

    return UtilityScore(
        cache_utility=cache_util,
        layout_utility=layout_util,
        expected_cache_savings_bytes=cache_total_savings,
        expected_layout_savings_bytes=total_savings,
        amortized_reorg_cost_bytes=amortized_reorg,
        payback_queries=payback,
        preferred_action=action,
        reason=reason,
    )


def passes_trigger_gates(
    *,
    confidence: float,
    query_score: float,
    per_query_saving_bytes: int,
    payback_queries: Optional[int],
    config: Optional[SmartTriggerConfig] = None,
) -> Tuple[bool, str]:
    """
    Check all minimum-threshold gates before reorganization.
    Returns (passes, reason_string).
    """
    cfg = config or SmartTriggerConfig()

    if confidence < cfg.min_confidence:
        return False, f"confidence {confidence:.3f} < min {cfg.min_confidence}"
    if query_score < cfg.min_query_frequency:
        return False, f"score {query_score:.1f} < min_frequency {cfg.min_query_frequency}"
    if per_query_saving_bytes < cfg.min_io_saving_bytes:
        return False, (
            f"per-query saving {per_query_saving_bytes // 1024}KB "
            f"< min {cfg.min_io_saving_bytes // 1024}KB"
        )
    if payback_queries is not None and payback_queries > cfg.max_payback_queries:
        return False, (
            f"payback {payback_queries} queries > max {cfg.max_payback_queries}"
        )
    return True, "all gates passed"
