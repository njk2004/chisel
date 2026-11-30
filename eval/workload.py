"""
Workload definition. Two or three phases, each hammering a different "hot"
column with range-filter queries. Columns and ranges are parameterized so
the same logic drives both the synthetic dataset (hot_a/hot_b/hot_c,
range 0-500) and the real airline dataset (ArrDelay/DepDelay/Distance).

For workload-shift experiment fairness:
  Phase 1: column_a (e.g. ArrDelay)
  Phase 2: column_b (e.g. DepDelay)
  Phase 3: column_c (e.g. Distance) — optional, controlled by three_phase flag

Each Query carries a global query_index so per-query plots can mark
workload-change and reorganization events on a single x-axis.

Workload kinds (airline):
  shift  - one hot filter column per phase, SELECT COUNT(*) (the original).
  agg    - same phases, but each query also aggregates payload columns
           (SELECT COUNT(*), SUM(p1), AVG(p2), MAX(p3) WHERE lo <= c < hi).
           Closer to real dashboard queries; a whole-column cache of the
           filter column alone cannot answer them.
  mixed  - two hot filter columns interleaved inside each phase, so the hot
           set is larger than one column and the budget has to choose.

`seed`/`jitter` replace the deterministic window walk with seeded random
window starts, so repeated runs (for confidence intervals) differ in the
queries they issue but are exactly reproducible from the seed.
"""
import random
from dataclasses import dataclass
from typing import List, Optional, Sequence, Tuple


@dataclass
class Query:
    filter_column: str
    lo: float
    hi: float
    phase: str
    query_index: int = 0  # global index across all phases, set by build_workload
    agg_columns: Tuple[str, ...] = ()

    @property
    def needed_columns(self) -> frozenset:
        return frozenset((self.filter_column,) + tuple(self.agg_columns))


def _starts(n: int, lo: float, hi: float, step_div: int, rng: Optional[random.Random]):
    span = hi - lo
    if rng is None:
        return [lo + (i * (span / step_div)) % span for i in range(n)]
    return [lo + rng.random() * span for _ in range(n)]


def build_workload(
    queries_per_phase: int = 250,
    column_a: str = "hot_a",
    column_b: str = "hot_b",
    column_c: Optional[str] = None,
    range_lo_a: float = 0,
    range_hi_a: float = 500,
    range_lo_b: float = 0,
    range_hi_b: float = 500,
    range_lo_c: float = 0,
    range_hi_c: float = 500,
    window_a: float = 20,
    window_b: float = 20,
    window_c: float = 20,
    # Legacy compat: flat args propagate to all phases
    shift_point: int = 30,
    range_lo: float = None,
    range_hi: float = None,
    window: float = None,
    seed: Optional[int] = None,
    jitter: bool = False,
    agg_columns: Optional[dict] = None,
):
    """shift_point accepted for backward compat; queries_per_phase controls
    each phase's length. column_c / range_*_c / window_c activate phase 3.
    agg_columns maps a filter column to the payload columns its queries
    aggregate (empty = COUNT(*) only)."""
    # Backward compat
    if range_lo is not None:
        range_lo_a = range_lo_b = range_lo_c = range_lo
    if range_hi is not None:
        range_hi_a = range_hi_b = range_hi_c = range_hi
    if window is not None:
        window_a = window_b = window_c = window

    rng = random.Random(seed) if jitter else None
    agg_columns = agg_columns or {}

    phases = [("phase1", column_a, range_lo_a, range_hi_a, window_a, 7),
              ("phase2", column_b, range_lo_b, range_hi_b, window_b, 11)]
    if column_c is not None:
        phases.append(("phase3", column_c, range_lo_c, range_hi_c, window_c, 13))

    queries = []
    idx = 0
    for phase, col, lo, hi, win, step_div in phases:
        for start in _starts(queries_per_phase, lo, hi, step_div, rng):
            queries.append(Query(filter_column=col, lo=start, hi=start + win, phase=phase,
                                 query_index=idx, agg_columns=tuple(agg_columns.get(col, ()))))
            idx += 1
    return queries


def build_mixed_workload(
    queries_per_phase: int,
    phases: Sequence[Sequence[Tuple[str, float, float, float]]],
    seed: Optional[int] = None,
    jitter: bool = False,
    agg_columns: Optional[dict] = None,
) -> List[Query]:
    """Each phase is a list of (column, range_lo, range_hi, window); queries
    within a phase round-robin over its columns."""
    rng = random.Random(seed) if jitter else None
    agg_columns = agg_columns or {}
    queries = []
    idx = 0
    for p, cols in enumerate(phases, start=1):
        starts = {c[0]: _starts(queries_per_phase, c[1], c[2], 7 + 4 * k, rng)
                  for k, c in enumerate(cols)}
        for i in range(queries_per_phase):
            col, lo, hi, win = cols[i % len(cols)]
            start = starts[col][i]
            queries.append(Query(filter_column=col, lo=start, hi=start + win, phase=f"phase{p}",
                                 query_index=idx, agg_columns=tuple(agg_columns.get(col, ()))))
            idx += 1
    return queries


# Convenience presets ---------------------------------------------------

def build_synthetic_workload(queries_per_phase: int = 250, three_phase: bool = True,
                             seed: Optional[int] = None, jitter: bool = False):
    return build_workload(
        queries_per_phase=queries_per_phase,
        column_a="hot_a", column_b="hot_b",
        column_c="hot_c" if three_phase else None,
        range_lo_a=0, range_hi_a=500, window_a=20,
        range_lo_b=0, range_hi_b=500, window_b=20,
        range_lo_c=0, range_hi_c=500, window_c=20,
        seed=seed, jitter=jitter,
    )


# Payload columns for the `agg` workload: never the filter column itself.
AIRLINE_AGG_COLUMNS = {
    "ArrDelay": ("Distance", "TaxiOut", "AirTime"),
    "DepDelay": ("Distance", "TaxiIn", "ActualElapsedTime"),
    "Distance": ("ArrDelay", "AirTime", "TaxiOut"),
    "AirTime": ("ArrDelay", "DepDelay", "Distance"),
}

_AIRLINE_RANGES = {
    # ArrDelay/DepDelay: minutes, most mass in [-30, 120]. 10-min window.
    "ArrDelay": (-30, 120, 10),
    "DepDelay": (-30, 120, 10),
    # Distance: miles, 0-5000. 200-mile window gives realistic selectivity.
    "Distance": (0, 5000, 200),
    # AirTime: minutes, 0-600. 20-min window.
    "AirTime": (0, 600, 20),
}


def build_airline_workload(queries_per_phase: int = 250, three_phase: bool = True,
                           kind: str = "shift", seed: Optional[int] = None,
                           jitter: bool = False):
    agg = AIRLINE_AGG_COLUMNS if kind in ("agg", "mixed_agg") else None
    if kind in ("mixed", "mixed_agg"):
        r = _AIRLINE_RANGES
        phases = [
            [("ArrDelay",) + r["ArrDelay"], ("DepDelay",) + r["DepDelay"]],
            [("Distance",) + r["Distance"], ("AirTime",) + r["AirTime"]],
        ]
        if three_phase:
            phases.append([("ArrDelay",) + r["ArrDelay"], ("Distance",) + r["Distance"]])
        return build_mixed_workload(queries_per_phase, phases, seed=seed, jitter=jitter,
                                    agg_columns=agg)
    if kind not in ("shift", "agg"):
        raise ValueError(f"unknown airline workload kind: {kind}")
    return build_workload(
        queries_per_phase=queries_per_phase,
        column_a="ArrDelay", column_b="DepDelay",
        column_c="Distance" if three_phase else None,
        range_lo_a=-30, range_hi_a=120, window_a=10,
        range_lo_b=-30, range_hi_b=120, window_b=10,
        range_lo_c=0, range_hi_c=5000, window_c=200,
        seed=seed, jitter=jitter, agg_columns=agg,
    )
