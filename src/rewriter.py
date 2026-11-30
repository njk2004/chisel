from pyspark.sql import SparkSession
import logging
import math

from src.objective import (
    ObjectiveConfig,
    LayoutCandidate,
    should_reorganize,
    estimate_per_query_io,
    amortization_window,
    sum_input_file_sizes,
    default_objective_config,
)
from src.config import CONFIG

logger = logging.getLogger(__name__)

TARGET_PARTITION_BYTES = 128 * 1024 * 1024
MIN_OUTPUT_PARTITIONS = 4
MAX_OUTPUT_PARTITIONS = 64


class Rewriter:
    def __init__(
        self,
        spark: SparkSession,
        profiler,
        budget_manager,
        metadata,
        objective_config: ObjectiveConfig = None,
        min_confidence: float = None,
        min_score: float = None,
        projected_future_queries: int = None,
    ):
        self.spark = spark
        self.profiler = profiler
        self.budget_manager = budget_manager
        self.metadata = metadata
        self.objective_config = objective_config or default_objective_config()
        self.min_confidence = min_confidence if min_confidence is not None else CONFIG.min_confidence_compact
        self.min_score = min_score if min_score is not None else CONFIG.min_score_compact
        self.projected_future_queries = (
            projected_future_queries if projected_future_queries is not None else CONFIG.projected_future_queries
        )

    def _sum_input_file_sizes(self, df) -> int:
        return sum_input_file_sizes(self.spark, df)

    def _passes_confidence_gate(self, column: str) -> bool:
        score = self.profiler.get_column_score(column)
        confidence = self.profiler.get_confidence(column)
        return score >= self.min_score and confidence >= self.min_confidence

    def _num_output_partitions(self, total_bytes: int) -> int:
        n = math.ceil(total_bytes / TARGET_PARTITION_BYTES) if total_bytes > 0 else MIN_OUTPUT_PARTITIONS
        return max(MIN_OUTPUT_PARTITIONS, min(MAX_OUTPUT_PARTITIONS, n))

    def run_tuning_loop(self, raw_data_path: str, output_base_path: str, force: bool = False) -> bool:
        """Builds a secondary copy sorted by the hottest column if the
        amortized objective says it pays for itself and the joint budget has
        room. Returns True if a layout was written and registered."""
        hot_column = self.profiler.get_hottest_column()
        if not hot_column:
            logger.info("No hot columns identified yet.")
            return False

        if not self._passes_confidence_gate(hot_column):
            confidence = self.profiler.get_confidence(hot_column)
            score = self.profiler.get_column_score(hot_column)
            logger.warning(
                "Layout rejected: confidence below threshold",
                extra={
                    "column": hot_column,
                    "score": score,
                    "confidence": confidence,
                    "min_score": self.min_score,
                    "min_confidence": self.min_confidence,
                },
            )
            return False

        output_path = f"{output_base_path.rstrip('/')}/sorted_by_{hot_column}"
        if not force and output_path in self.metadata.get_all_layouts():
            logger.info("Layout already exists, skipping", extra={"output_path": output_path})
            return False

        df_raw = self.spark.read.parquet(raw_data_path)
        total_bytes = self._sum_input_file_sizes(df_raw)
        if total_bytes <= 0:
            logger.warning("Layout rejected: could not determine input size", extra={"path": raw_data_path})
            return False

        # Per-query scan cost now vs. after sorting, then amortize over the
        # projected number of future queries (see objective.should_reorganize).
        current_per_query, after_per_query = estimate_per_query_io(self.profiler, hot_column, total_bytes)
        window = amortization_window(self.profiler, hot_column, self.projected_future_queries)
        rewrite_cost_bytes = total_bytes * 2  # one full read + one full write

        candidate = LayoutCandidate(
            sort_column=hot_column,
            estimated_size_bytes=total_bytes,
            estimated_io_bytes=after_per_query,
            rewrite_cost_bytes=rewrite_cost_bytes,
        )

        should, J_before, J_after = should_reorganize(
            candidate,
            current_io_bytes=current_per_query,
            current_storage_bytes=self.budget_manager.current_used,
            config=self.objective_config,
            projected_future_queries=window,
        )

        if not should:
            logger.info(
                "Layout rejected: objective function does not improve",
                extra={"column": hot_column, "J_before": J_before, "J_after": J_after, "window": window},
            )
            return False

        if not self.budget_manager.request_allocation(total_bytes):
            logger.warning("Layout rejected: Storage budget exceeded.")
            return False

        # Range-partition so each output file covers a narrow slice of the
        # sort column (file-level pruning), then sort inside each file
        # (row-group-level pruning). coalesce(4)+sortWithinPartitions on a
        # multi-GB table gave a few huge files and no file-level clustering.
        num_parts = self._num_output_partitions(total_bytes)
        candidate_df = df_raw.repartitionByRange(num_parts, hot_column).sortWithinPartitions(hot_column)

        try:
            candidate_df.write.mode("overwrite").parquet(output_path)
        except Exception as e:
            logger.error("Failed to write reorganized layout", extra={"output_path": output_path, "error": str(e)})
            return False

        written_df = self.spark.read.parquet(output_path)
        after_scan_bytes = self._sum_input_file_sizes(written_df)

        # What the budget manager ranks eviction by: I/O bytes this layout is
        # expected to save over the window. (This used to be raw_size minus
        # sorted_size, which is ~0, so every layout looked worthless and was
        # always the first thing evicted.)
        io_benefit = float(max(0, (current_per_query - after_per_query) * window))

        self.metadata.register_layout(output_path, hot_column, after_scan_bytes, io_benefit)
        logger.info(
            "Successfully created secondary layout",
            extra={
                "column": hot_column,
                "output_path": output_path,
                "J_before": J_before,
                "J_after": J_after,
                "size_bytes": after_scan_bytes,
                "io_benefit_bytes": io_benefit,
            },
        )
        return True
