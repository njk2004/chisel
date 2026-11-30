from dataclasses import dataclass
from typing import Optional
import logging
import os

logger = logging.getLogger(__name__)

# Fraction of the current per-query scan that a sorted layout is assumed to
# still need to read (i.e. 0.3 => sorted layout prunes ~70% of the scan).
# Matches the constant eval/baselines_real.py::ChiselRunner uses.
DEFAULT_PRUNING_FACTOR = 0.3


@dataclass
class ObjectiveConfig:
    alpha: float = 1.0
    beta: float = 1.0
    gamma: float = 1.0


@dataclass
class LayoutCandidate:
    sort_column: str
    estimated_size_bytes: int
    estimated_io_bytes: int
    rewrite_cost_bytes: int
    cache_footprint_bytes: int = 0


def compute_objective(
    candidate: LayoutCandidate,
    current_io_bytes: int,
    current_storage_bytes: int,
    config: ObjectiveConfig,
) -> float:
    """Net cost of adopting `candidate` relative to staying put (lower is
    better; negative means adopting it is a net win).

        J = -alpha * I_saved + beta * dS + gamma * C

    I_saved : I/O bytes the candidate saves  (a BENEFIT, so it is subtracted)
    dS      : extra storage the candidate adds (new copy + its cache footprint)
    C       : one-time rewrite cost

    `current_storage_bytes` is accepted for API compatibility; the storage
    term is the *added* storage, which does not depend on what is already
    stored.
    """
    I_saved = max(0, current_io_bytes - candidate.estimated_io_bytes)
    dS = candidate.estimated_size_bytes + candidate.cache_footprint_bytes
    C = candidate.rewrite_cost_bytes

    J = -config.alpha * I_saved + config.beta * dS + config.gamma * C
    logger.debug(f"Objective J = -{config.alpha}*{I_saved} + {config.beta}*{dS} + {config.gamma}*{C} = {J}")
    return J


def should_reorganize(
    candidate: LayoutCandidate,
    current_io_bytes: int,
    current_storage_bytes: int,
    config: ObjectiveConfig,
    min_improvement: float = 0.0,
    projected_future_queries: int = 1,
) -> tuple[bool, float, float]:
    """Decide whether building `candidate` pays for itself.

    `current_io_bytes` / `candidate.estimated_io_bytes` are *per-query* scan
    costs. The layout's rewrite cost and storage are paid once, but its I/O
    saving is collected on every future query, so the I/O terms are scaled by
    `projected_future_queries`. Comparing a single query's saving against the
    whole-dataset rewrite cost (projected_future_queries=1) can essentially
    never favour reorganizing, which is why callers should pass the window.

    Callers that already amortize their own I/O estimates (e.g.
    eval/baselines_real.py::ChiselRunner) can keep the default of 1.
    """
    n = max(1, int(projected_future_queries))
    J_before = config.alpha * current_io_bytes * n + config.beta * current_storage_bytes
    J_after = (
        config.alpha * candidate.estimated_io_bytes * n
        + config.beta * (current_storage_bytes + candidate.estimated_size_bytes + candidate.cache_footprint_bytes)
        + config.gamma * candidate.rewrite_cost_bytes
    )
    improvement = J_before - J_after
    should = improvement > min_improvement
    logger.info(
        f"Reorganization decision: window={n}, J_before={J_before:.2f}, J_after={J_after:.2f}, "
        f"improvement={improvement:.2f}, should_reorganize={should}"
    )
    return should, J_before, J_after


def sum_input_file_sizes(spark, df) -> int:
    """Total on-storage bytes of the files backing `df` (local or s3a)."""
    total = 0
    for file_path in df.inputFiles():
        if not file_path:
            continue
        try:
            if file_path.startswith("file://"):
                local_path = file_path.replace("file://", "")
                if os.path.isdir(local_path):
                    for root, _, files in os.walk(local_path):
                        for name in files:
                            total += os.path.getsize(os.path.join(root, name))
                elif os.path.exists(local_path):
                    total += os.path.getsize(local_path)
            else:
                jvm_path = spark._jvm.org.apache.hadoop.fs.Path(file_path)
                fs = jvm_path.getFileSystem(spark._jsc.hadoopConfiguration())
                total += fs.getFileStatus(jvm_path).getLen()
        except Exception as e:  # py4j.Py4JJavaError is not an OSError
            logger.warning(f"Failed to get size for {file_path}: {e}")
            continue
    return total


def estimate_per_query_io(
    profiler,
    hot_column: str,
    total_bytes: int,
    pruning_factor: float = DEFAULT_PRUNING_FACTOR,
) -> tuple[int, int]:
    """Per-query scan cost on the current layout vs. on a layout sorted by
    `hot_column`, in real bytes (same units as the dataset's file sizes).

    Returns (current_per_query_bytes, after_per_query_bytes).
    """
    confidence = profiler.get_confidence(hot_column)
    range_key = profiler.get_hottest_range(hot_column)
    range_confidence = profiler.get_range_confidence(hot_column, range_key) if range_key else 0.0

    selectivity = confidence * range_confidence if range_confidence > 0 else confidence
    selectivity = max(0.01, min(1.0, selectivity))

    current = int(total_bytes * selectivity)
    after = int(current * pruning_factor)
    return current, after


def amortization_window(profiler, hot_column: str, projected_future_queries: int) -> int:
    """How many future queries the rewrite cost is amortized over: the
    projected workload size scaled by how dominant `hot_column` is."""
    return max(1, int(projected_future_queries * profiler.get_confidence(hot_column)))


def estimate_io_reduction(
    profiler,
    hot_column: str,
    raw_data_path: str,
    spark,
    sample_fraction: float = 0.1,
) -> tuple[int, int]:
    """Kept for backward compatibility. Returns
    (estimated_per_query_io_AFTER_reorg_bytes, current_per_query_io_bytes).

    Previously this returned the I/O *saved* (not the I/O remaining) using a
    hard-coded 100 bytes/row, which made a hotter column look *worse*, and it
    triggered two extra full-table scans just to count rows. It now works in
    real file bytes. `sample_fraction` is ignored.
    """
    df_raw = spark.read.parquet(raw_data_path)
    total_bytes = sum_input_file_sizes(spark, df_raw)
    if total_bytes == 0:
        return 0, 0
    current, after = estimate_per_query_io(profiler, hot_column, total_bytes)
    return after, current


def estimate_rewrite_cost(raw_data_path: str, spark, coalesce_partitions: int = 4) -> int:
    """One full read + one full write of the dataset."""
    df_raw = spark.read.parquet(raw_data_path)
    return sum_input_file_sizes(spark, df_raw) * 2


def default_objective_config() -> ObjectiveConfig:
    return ObjectiveConfig(
        alpha=float(os.getenv("CHISEL_ALPHA", "1.0")),
        beta=float(os.getenv("CHISEL_BETA", "1.0")),
        gamma=float(os.getenv("CHISEL_GAMMA", "1.0")),
    )
