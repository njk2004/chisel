"""
Real baseline runners, wired to the actual src/ components.

FAIRNESS NOTES:
  1. Setup/rewrite cost measured for ALL baselines (not just CHISEL),
     including the bytes each setup/rewrite read from object storage.
  2. Every sorted layout (Static-Sort, Static-Sort-Alt, Oracle, CHISEL) is
     written by the same `write_sorted_layout()`: range partitioning on the
     sort column (with a tie-breaker so heavy keys / NULLs cannot pile into
     one task) + sort within partitions. Previously Static-Sort used
     round-robin `repartition(32)`, so each of its files spanned the whole
     key domain and it was a weaker layout than CHISEL's.
  3. File-level skipping (per-file min/max from Parquet footers,
     common/file_stats.py) is applied identically to every runner.
  4. Per-query records carry both Spark's input bytes (`bytes_read`, which
     also counts scans of in-memory cached data) and storage-side bytes /
     GET requests measured from the S3A connector (`storage_bytes_read`,
     `storage_get_requests`), plus `served_from` = raw | compacted | layout
     | cache, so steady-state and cache-hit splits need no post-hoc guessing.
  5. Adaptation lag is NOT_ADAPTIVE for non-adaptive baselines (not zero).

Core baselines:
  1. IngestOrderRunner       - no optimization
  2. StaticCompactionRunner  - one-shot compaction
  3. StaticZOrderRunner      - one-shot sort on fixed column ("Static-Sort")
  4. StaticZOrderRunnerAlt   - fixed sort on a different column
  5. PixelsStyleRunner       - compaction + independent LRU column cache
  6. ChiselRunner            - full adaptive system
  (optional) StaticOracleRunner - one sorted copy per workload filter column,
     built up front with no budget: a lower bound on scan bytes.

CHISEL ablation variants (each removes or changes exactly one component):
  chisel_no_cache          - no cache layer, sorted layouts only
  chisel_no_sort           - no sorted-layout reorganization, cache only
  chisel_profiler_only     - profiler runs, no physical action
  chisel_no_budget         - unlimited budget (no eviction)
  chisel_no_adaptation     - frozen after the first reorganization
  chisel_no_decay          - profiler without decay (lambda = 1)
  chisel_no_amortization   - rewrite cost compared with ONE query's saving (W = 1)
  chisel_no_file_skipping  - reads every file of the chosen layout
  chisel_no_smart_trigger  - objective gate only, no utility/payback gates
Legacy names (chisel_no_hot_col_sort, chisel_no_compaction,
chisel_no_budget_mgr, chisel_no_incremental) are kept as aliases.
"""
import dataclasses
import os
import time
import logging
import threading
import uuid
import math

from pyspark.sql import functions as F

from common.spark_metrics import SparkQueryMetrics
from common.s3_utils import prefix_size_bytes, prefix_exists, delete_prefix, put_json, get_json
from common.s3a_stats import S3AStats
from common.file_stats import FileZoneMapIndex, split_s3a_path
from common.spark_cache_utils import cache_column, uncache
from src import LayoutProfiler, ObjectiveConfig, LayoutCandidate, compute_objective, should_reorganize
from src.config import CONFIG
from src.budget_manager import BudgetManager, ArtifactType
from src.cache_manager import CacheManager
from src.metadata_layer import MetadataLayer
from src.query_router import QueryRouter
from src.scheduler import ReorganizationScheduler, SchedulerConfig, TriggerMode
from src.reorg_queue import AsyncReorgQueue, ReorgJob, ReorgEvent, TriggerDecisionLog
from src.smart_trigger import SmartTriggerConfig, compute_utility, passes_trigger_gates

logger = logging.getLogger(__name__)

WHOLE_TABLE_ROW_GROUP = -1
NOT_ADAPTIVE = "not_adaptive"

TARGET_PARTITION_BYTES = 128 * 1024 * 1024
MIN_OUTPUT_PARTITIONS = 4
MAX_OUTPUT_PARTITIONS = 64
COMPACTION_FILES = 16

# Bump when the physical layout written by write_sorted_layout() changes, so
# --reuse-static-layouts never reuses a copy written by an older writer.
WRITER_VERSION = "range-tiebreak-v2"
SETUP_MARKER = "_chisel_setup.json"

_TIEBREAK_COL = "__chisel_tiebreak"


def _num_output_partitions(total_bytes: int, override: int = 0) -> int:
    if override > 0:
        return override
    n = math.ceil(total_bytes / TARGET_PARTITION_BYTES) if total_bytes > 0 else MIN_OUTPUT_PARTITIONS
    return max(MIN_OUTPUT_PARTITIONS, min(MAX_OUTPUT_PARTITIONS, n))


def write_sorted_layout(df, column: str, path: str, num_parts: int, row_group_bytes: int = 0):
    """The one sorted-copy writer shared by every sorted baseline and CHISEL.

    Range partitioning makes each output file cover a disjoint slice of the
    key domain (which is what file-level and row-group skipping exploit).
    The monotonically-increasing tie-breaker splits runs of equal keys
    (e.g. ArrDelay = 0, or NULL) across partitions instead of sending them
    all to one straggler task."""
    out = (
        df.withColumn(_TIEBREAK_COL, F.monotonically_increasing_id())
        .repartitionByRange(num_parts, F.col(column).asc_nulls_last(), F.col(_TIEBREAK_COL))
        .sortWithinPartitions(F.col(column).asc_nulls_last())
        .drop(_TIEBREAK_COL)
    )
    writer = out.write.mode("overwrite")
    if row_group_bytes > 0:
        writer = writer.option("parquet.block.size", str(row_group_bytes))
    writer.parquet(path)


def write_compacted(df, path: str, num_files: int = COMPACTION_FILES, row_group_bytes: int = 0):
    writer = df.repartition(num_files).write.mode("overwrite")
    if row_group_bytes > 0:
        writer = writer.option("parquet.block.size", str(row_group_bytes))
    writer.parquet(path)


# ---------------------------------------------------------------------------
# BaselineRunner
# ---------------------------------------------------------------------------

class BaselineRunner:
    name = "base"
    is_adaptive = False
    # Set by eval/run_eval_real.py --reuse-static-layouts.
    reuse_static_layouts = False

    def __init__(self, spark, bucket: str, raw_prefix: str, work_prefix: str):
        self.spark = spark
        self.bucket = bucket
        self.raw_prefix = raw_prefix
        self.work_prefix = work_prefix
        self.raw_path = f"s3a://{bucket}/{raw_prefix}"
        self.metrics = SparkQueryMetrics(spark)
        self.s3a = S3AStats(spark)
        self.zone_maps = FileZoneMapIndex()
        self.file_skipping = CONFIG.file_skipping
        self.per_query = []
        self.reorg_events = []
        self._base_df_cache = {}
        self._file_df_cache = {}
        self._cached_column_dfs = {}     # filter column -> cached DataFrame
        self._cached_column_sets = {}    # filter column -> frozenset of cached columns

        self.setup_wall_time_s: float = 0.0
        self.setup_bytes_written: int = 0
        self.setup_storage_bytes_read: int = 0
        self.setup_reused: bool = False
        self._cache_hits: int = 0
        self._cache_misses: int = 0
        self.reorg_overhead_events = []
        self.budget_snapshots = []
        self._query_counter: int = 0
        self._cache_materialization_time_s: float = 0.0
        self._cache_materialization_bytes: int = 0
        self._cache_fill_storage_bytes: int = 0
        # filter column -> (size of its rejected cache fill, query counter at rejection)
        self._cache_rejected = {}

    # -- setup helpers -----------------------------------------------------

    def setup(self):
        pass

    def _build_or_reuse(self, prefix: str, kind: str, build_fn):
        """Run build_fn() to write `prefix`, measuring wall time, bytes
        written and bytes read from storage. With reuse_static_layouts, a
        copy written earlier by the same writer is reused and its recorded
        build cost is reported (setup_reused=True)."""
        marker_key = f"{prefix}/{SETUP_MARKER}"
        if self.reuse_static_layouts:
            marker = get_json(self.bucket, marker_key)
            # The same work/ prefix is used for every dataset size, so a copy
            # is only reusable if it was built from this exact raw prefix.
            if (marker and marker.get("writer") == WRITER_VERSION and marker.get("kind") == kind
                    and marker.get("raw_prefix") == self.raw_prefix):
                logger.info(f"[{self.name}] reusing {prefix} (built in {marker['seconds']:.1f}s)")
                self.setup_reused = True
                return marker
        before = self.s3a.snapshot()
        t0 = time.perf_counter()
        build_fn()
        seconds = time.perf_counter() - t0
        read = self.s3a.delta(before, self.s3a.snapshot()).bytes_read or 0
        marker = {
            "writer": WRITER_VERSION, "kind": kind, "raw_prefix": self.raw_prefix, "seconds": seconds,
            "bytes_written": prefix_size_bytes(self.bucket, prefix),
            "storage_bytes_read": read,
        }
        put_json(self.bucket, marker_key, marker)
        logger.info(f"[{self.name}] built {prefix}: {seconds:.1f}s, "
                    f"{marker['bytes_written'] / 1e9:.2f} GB written, {read / 1e9:.2f} GB read")
        return marker

    def _add_setup_cost(self, marker: dict):
        self.setup_wall_time_s += marker["seconds"]
        self.setup_bytes_written += marker["bytes_written"]
        self.setup_storage_bytes_read += marker.get("storage_bytes_read", 0)

    def teardown(self):
        for df in self._cached_column_dfs.values():
            uncache(df)
        self._cached_column_dfs.clear()
        self._cached_column_sets.clear()

    def storage_overhead_bytes(self) -> int:
        return prefix_size_bytes(self.bucket, self.work_prefix)

    def cache_bytes_used(self) -> int:
        return 0

    def path_for(self, filter_column: str) -> str:
        return self.raw_path

    def served_from_path(self, path: str, filter_column: str) -> str:
        return "raw" if path == self.raw_path else "layout"

    # -- data access -------------------------------------------------------

    def _get_base_df(self, path: str):
        if path not in self._base_df_cache:
            self._base_df_cache[path] = self.spark.read.parquet(path)
        return self._base_df_cache[path]

    def _forget_path(self, path: str):
        self._base_df_cache.pop(path, None)
        self.zone_maps.forget(path)
        # list(keys()) is a single C-level copy: safe if the async reorg
        # worker calls this while the query thread adds entries.
        for key in [k for k in list(self._file_df_cache.keys()) if k[0] == path]:
            self._file_df_cache.pop(key, None)

    def _df_for_path(self, path: str, query):
        """DataFrame over `path`, restricted to the files whose zone map
        overlaps the query's range when file skipping is on.
        Returns (df, num_files or None for 'all files')."""
        if self.file_skipping:
            files = self.zone_maps.files_for(path, query.filter_column, query.lo, query.hi)
            if files is not None:
                key = (path, tuple(files))
                if key not in self._file_df_cache:
                    schema = self._get_base_df(path).schema
                    self._file_df_cache[key] = self.spark.read.schema(schema).parquet(*files)
                return self._file_df_cache[key], len(files)
        return self._get_base_df(path), None

    def _cache_covers(self, query) -> bool:
        cols = self._cached_column_sets.get(query.filter_column)
        return cols is not None and query.needed_columns <= cols

    def _query_is_cache_hit(self, query) -> bool:
        return False

    def _resolve_source(self, query):
        """(df, served_from, active_path, num_files)"""
        if self._query_is_cache_hit(query):
            return self._cached_column_dfs[query.filter_column], "cache", "memory", 0
        path = self.path_for(query.filter_column)
        df, n_files = self._df_for_path(path, query)
        return df, self.served_from_path(path, query.filter_column), path, n_files

    def _reorg_in_flight(self) -> bool:
        return False

    @staticmethod
    def _execute(df, query):
        filtered = df.filter(
            (F.col(query.filter_column) >= query.lo) & (F.col(query.filter_column) < query.hi)
        )
        if not query.agg_columns:
            return filtered.count()
        aggs = [F.count(F.lit(1)).alias("__n")]
        fns = (F.sum, F.avg, F.max)
        for i, c in enumerate(query.agg_columns):
            aggs.append(fns[i % len(fns)](F.col(c)))
        return filtered.agg(*aggs).collect()[0]["__n"]

    def warmup(self, queries):
        """Unmeasured queries on the raw path (same for every runner): warms
        the JVM, S3A connection pool and MinIO before measurement. They are
        not recorded and do not reach any profiler."""
        base = self._get_base_df(self.raw_path)
        for q in queries:
            self._execute(base, q)

    def run_query(self, query):
        t_plan = time.perf_counter()
        df, served_from, active_path, n_files = self._resolve_source(query)
        planning_ms = (time.perf_counter() - t_plan) * 1000.0
        is_hit = served_from == "cache"
        if is_hit:
            self._cache_hits += 1
        else:
            self._cache_misses += 1
        concurrent = self._reorg_in_flight()

        before = self.s3a.snapshot() if self.s3a.available else None
        t0 = time.perf_counter()
        with self.metrics.query_scope():
            count = self._execute(df, query)
        latency_ms = (time.perf_counter() - t0) * 1000.0
        io = self.s3a.delta(before, self.s3a.snapshot()) if before is not None else None

        record = {
            "query_index": getattr(query, "query_index", self._query_counter),
            "phase": query.phase,
            "filter_column": query.filter_column,
            "agg_columns": list(query.agg_columns),
            "row_count": count,
            "bytes_read": None,                 # Spark inputBytes (filled at finalize)
            "num_tasks": None,
            "storage_bytes_read": io.bytes_read if io else None,
            "storage_get_requests": io.get_requests if io else None,
            "storage_open_ops": io.open_ops if io else None,
            "files_scanned": n_files,           # None = every file of the source
            "served_from": served_from,
            "latency_ms": latency_ms,
            "planning_ms": planning_ms,
            "cache_hit": is_hit,
            "active_layout": active_path,
            "concurrent_reorg": concurrent,
            "hot_col_score": None,
            "profiler_confidence": None,
            "cache_state": None,
            "budget_state": None,
            "reorg_event": False,
            # Latency breakdown (maintenance tasks are 0 for static baselines)
            "query_latency_ms": latency_ms,
            "cache_materialization_latency_ms": 0.0,
            "reorg_latency_ms": 0.0,
        }
        self.per_query.append(record)
        return record

    def start_metrics_batch(self):
        self.metrics.start_batch()

    def finalize_metrics(self, settle_seconds: float = 1.0):
        io_results = self.metrics.finish_batch(len(self.per_query), settle_seconds=settle_seconds)
        for record, io in zip(self.per_query, io_results):
            record["bytes_read"] = io.bytes_read
            record["num_tasks"] = io.num_tasks

    def on_query_complete(self, query, record):
        pass

    # -- shared cache fill ---------------------------------------------------

    def _materialize_cache(self, source_path: str, columns):
        """Cache `columns` of `source_path` in Spark memory. Returns
        (cached_df, real_bytes)."""
        base_df = self._get_base_df(source_path)
        before = self.s3a.snapshot()
        t0 = time.perf_counter()
        cached_df, real_bytes, _ = cache_column(self.spark, base_df, sorted(columns))
        self._cache_materialization_time_s += time.perf_counter() - t0
        self._cache_materialization_bytes += real_bytes
        self._cache_fill_storage_bytes += self.s3a.delta(before, self.s3a.snapshot()).bytes_read or 0
        return cached_df, real_bytes

    CACHE_RETRY_QUERIES = 25

    def _cache_fill_blocked(self, column: str, capacity_bytes: int) -> bool:
        """After a fill was rejected, never retry one that cannot fit at all,
        and retry others only every CACHE_RETRY_QUERIES queries, instead of
        re-materializing (a full column scan) after every query."""
        rejected = self._cache_rejected.get(column)
        if rejected is None:
            return False
        size, at = rejected
        return size > capacity_bytes or self._query_counter - at < self.CACHE_RETRY_QUERIES

    def _reconcile_cache_eviction(self):
        live_keys = {k[1] for k in self.cache.get_all_cached_entries().keys()}
        for column in list(self._cached_column_dfs.keys()):
            if column not in live_keys:
                uncache(self._cached_column_dfs.pop(column))
                self._cached_column_sets.pop(column, None)


# ---------------------------------------------------------------------------
# Baseline 1: Ingest-order
# ---------------------------------------------------------------------------

class IngestOrderRunner(BaselineRunner):
    name = "ingest_order"
    is_adaptive = False

    def storage_overhead_bytes(self) -> int:
        # Ingest order keeps no copy. (Listing the shared work/ prefix here
        # used to report leftovers of earlier runs as this baseline's storage.)
        return 0


# ---------------------------------------------------------------------------
# Baseline 2: Static compaction
# ---------------------------------------------------------------------------

class StaticCompactionRunner(BaselineRunner):
    name = "static_compaction"
    is_adaptive = False

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.compact_prefix = f"{self.work_prefix}/compacted"
        self.compact_path = f"s3a://{self.bucket}/{self.compact_prefix}"

    def setup(self):
        logger.info("[static_compaction] rewriting raw data into fewer, larger files")
        marker = self._build_or_reuse(
            self.compact_prefix, "compacted",
            lambda: write_compacted(self.spark.read.parquet(self.raw_path), self.compact_path,
                                    row_group_bytes=CONFIG.layout_row_group_bytes),
        )
        self._add_setup_cost(marker)

    def path_for(self, filter_column: str) -> str:
        return self.compact_path

    def served_from_path(self, path, filter_column):
        return "compacted"

    def storage_overhead_bytes(self) -> int:
        return prefix_size_bytes(self.bucket, self.compact_prefix)


# ---------------------------------------------------------------------------
# Baseline 3: Static sort ("static_zorder" in file names; single-column sort)
# ---------------------------------------------------------------------------

class StaticZOrderRunner(BaselineRunner):
    name = "static_zorder"
    is_adaptive = False

    def __init__(self, *args, zorder_column: str, **kwargs):
        super().__init__(*args, **kwargs)
        self.zorder_column = zorder_column
        self.sorted_prefix = f"{self.work_prefix}/zorder_{zorder_column}"
        self.sorted_path = f"s3a://{self.bucket}/{self.sorted_prefix}"

    def setup(self):
        logger.info(f"[{self.name}] building static sorted layout on {self.zorder_column}")
        raw_bytes = prefix_size_bytes(self.bucket, self.raw_prefix)
        num_parts = _num_output_partitions(raw_bytes, CONFIG.num_output_partitions)
        marker = self._build_or_reuse(
            self.sorted_prefix, f"sorted:{self.zorder_column}:{num_parts}",
            lambda: write_sorted_layout(self.spark.read.parquet(self.raw_path), self.zorder_column,
                                        self.sorted_path, num_parts, CONFIG.layout_row_group_bytes),
        )
        self._add_setup_cost(marker)

    def path_for(self, filter_column: str) -> str:
        if filter_column == self.zorder_column:
            return self.sorted_path
        return self.raw_path

    def storage_overhead_bytes(self) -> int:
        return prefix_size_bytes(self.bucket, self.sorted_prefix)


class StaticZOrderRunnerAlt(StaticZOrderRunner):
    name = "static_zorder_alt"


class StaticOracleRunner(BaselineRunner):
    """One sorted copy per workload filter column, built before the first
    query, unlimited storage. Not deployable (it needs the future workload);
    it bounds how many bytes a perfect layout choice could save. Shares
    prefixes with Static-Sort so --reuse-static-layouts reuses those copies."""
    name = "static_oracle"
    is_adaptive = False

    def __init__(self, *args, columns, **kwargs):
        super().__init__(*args, **kwargs)
        self.columns = list(dict.fromkeys(columns))
        self.paths = {c: f"s3a://{self.bucket}/{self.work_prefix}/zorder_{c}" for c in self.columns}

    def setup(self):
        raw_bytes = prefix_size_bytes(self.bucket, self.raw_prefix)
        num_parts = _num_output_partitions(raw_bytes, CONFIG.num_output_partitions)
        raw_df = self.spark.read.parquet(self.raw_path)
        for c in self.columns:
            prefix = f"{self.work_prefix}/zorder_{c}"
            marker = self._build_or_reuse(
                prefix, f"sorted:{c}:{num_parts}",
                lambda c=c: write_sorted_layout(raw_df, c, self.paths[c], num_parts,
                                                CONFIG.layout_row_group_bytes),
            )
            self._add_setup_cost(marker)

    def path_for(self, filter_column: str) -> str:
        return self.paths.get(filter_column, self.raw_path)

    def storage_overhead_bytes(self) -> int:
        return sum(prefix_size_bytes(self.bucket, f"{self.work_prefix}/zorder_{c}") for c in self.columns)


class DeltaZOrderRunner(BaselineRunner):
    """Delta Lake (OSS 3.2.0) table, Z-ordered once on all workload filter
    columns with OPTIMIZE ... ZORDER BY: the multi-column clustering a
    lakehouse user would set up by hand. It needs the filter columns in
    advance, like the oracle, but keeps a single copy.

    Queries go through Delta's own reader, so file skipping uses the per-file
    statistics in the Delta transaction log (not our footer zone maps), and
    row-group pruning happens in Spark's Parquet reader as for every method.
    Requires CHISEL_ENABLE_DELTA=true when the Spark session is built.
    """
    name = "delta_zorder"
    is_adaptive = False

    def __init__(self, *args, columns, **kwargs):
        super().__init__(*args, **kwargs)
        self.columns = list(dict.fromkeys(columns))
        self.delta_prefix = f"{self.work_prefix}/delta_zorder"
        self.delta_path = f"s3a://{self.bucket}/{self.delta_prefix}"
        self.file_skipping = False   # Delta skips files itself, from its log

    def _build(self, num_files: int):
        raw_bytes = prefix_size_bytes(self.bucket, self.raw_prefix)
        # Target file size of OPTIMIZE (DeltaSQLConf DELTA_OPTIMIZE_MAX_FILE_SIZE,
        # default 1 GiB). Sized for ~num_files output files, like the other layouts.
        target = max(16 * 1024 * 1024, raw_bytes // max(1, num_files))
        self.spark.conf.set("spark.databricks.delta.optimize.maxFileSize", str(target))
        (self.spark.read.parquet(self.raw_path)
         .write.format("delta").mode("overwrite").save(self.delta_path))
        cols = ", ".join(self.columns)
        self.spark.sql(f"OPTIMIZE delta.`{self.delta_path}` ZORDER BY ({cols})")
        # Drop the pre-OPTIMIZE files so storage counts the Z-ordered copy only.
        self.spark.sql(f"VACUUM delta.`{self.delta_path}` RETAIN 0 HOURS")

    def setup(self):
        num_files = CONFIG.num_output_partitions or 32
        logger.info(f"[{self.name}] Delta table Z-ordered by {self.columns} into ~{num_files} files")
        marker = self._build_or_reuse(
            self.delta_prefix, f"delta-zorder:{','.join(self.columns)}:{num_files}",
            lambda: self._build(num_files),
        )
        self._add_setup_cost(marker)

    def _get_base_df(self, path: str):
        if path not in self._base_df_cache:
            if path == self.delta_path:
                self._base_df_cache[path] = self.spark.read.format("delta").load(path)
            else:
                self._base_df_cache[path] = self.spark.read.parquet(path)
        return self._base_df_cache[path]

    def path_for(self, filter_column: str) -> str:
        return self.delta_path

    def storage_overhead_bytes(self) -> int:
        return prefix_size_bytes(self.bucket, self.delta_prefix)


# ---------------------------------------------------------------------------
# Baseline 4: Pixels-style — compaction + independent fixed-budget cache
# ---------------------------------------------------------------------------

class PixelsStyleRunner(BaselineRunner):
    name = "pixels_style"
    is_adaptive = False

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.compact_prefix = f"{self.work_prefix}/pixels_compacted"
        self.compact_path = f"s3a://{self.bucket}/{self.compact_prefix}"
        self.profiler = LayoutProfiler(decay_factor=CONFIG.decay_factor)
        self.cache = CacheManager(max_size_bytes=CONFIG.pixels_cache_budget_bytes)
        self.independent_cache_budget_bytes = CONFIG.pixels_cache_budget_bytes
        self._query_counter = 0

    def setup(self):
        logger.info("[pixels_style] one-shot compaction (fixed, independent of cache budget)")
        marker = self._build_or_reuse(
            self.compact_prefix, "compacted",
            lambda: write_compacted(self.spark.read.parquet(self.raw_path), self.compact_path,
                                    row_group_bytes=CONFIG.layout_row_group_bytes),
        )
        self._add_setup_cost(marker)

    def path_for(self, filter_column: str) -> str:
        return self.compact_path

    def served_from_path(self, path, filter_column):
        return "compacted"

    def storage_overhead_bytes(self) -> int:
        return prefix_size_bytes(self.bucket, self.compact_prefix)

    def cache_bytes_used(self) -> int:
        return self.cache.backend.total_size_bytes()

    def _query_is_cache_hit(self, query) -> bool:
        return self._cache_covers(query)

    def on_query_complete(self, query, record):
        self.profiler.record_query_access(columns_filtered=[query.filter_column])
        self.profiler.apply_decay()
        self._query_counter += 1

        if self._cache_covers(query):
            return

        if not self.profiler.should_compact(
            query.filter_column, min_confidence=CONFIG.min_confidence_compact, min_score=CONFIG.min_score_compact
        ):
            return

        if self._cache_fill_blocked(query.filter_column, self.independent_cache_budget_bytes):
            return
        cached_df, real_bytes = self._materialize_cache(self.compact_path, query.needed_columns)
        # benefit_score=0 -> the backend evicts in pure LRU order, as described
        # for this baseline (no benefit model, no shared budget).
        accepted = self.cache.populate(
            self.compact_path, query.filter_column, WHOLE_TABLE_ROW_GROUP,
            size_bytes=real_bytes, benefit_score=0.0,
        )
        if not accepted:
            uncache(cached_df)
            self._cache_rejected[query.filter_column] = (real_bytes, self._query_counter)
            return

        old = self._cached_column_dfs.pop(query.filter_column, None)
        if old is not None:
            uncache(old)
        self._cached_column_dfs[query.filter_column] = cached_df
        self._cached_column_sets[query.filter_column] = query.needed_columns
        self._reconcile_cache_eviction()

        self.budget_snapshots.append({
            "query_index": self._query_counter,
            "layout_bytes": self.storage_overhead_bytes(),
            "cache_bytes": self.cache_bytes_used(),
            "cache_utilization": self.cache_bytes_used() / self.independent_cache_budget_bytes,
        })


# ---------------------------------------------------------------------------
# Baseline 5: CHISEL — full adaptive system
# ---------------------------------------------------------------------------

class ChiselRunner(BaselineRunner):
    """
    Full adaptive CHISEL runner.

    All tunables come from `self.params` (a copy of CONFIG with this
    variant's / sweep point's overrides applied), so ablations and sweeps
    are plain parameter changes instead of module reloads.
    """
    name = "chisel"
    is_adaptive = True

    # Ablation switches (overridden by the variant subclasses below).
    variant_overrides: dict = {}
    enable_cache = True
    enable_sort = True
    freeze_after_first_reorg = False
    use_smart_trigger = True
    prefix_tag = "chisel"

    def __init__(self, *args, overrides: dict = None, **kwargs):
        merged = dict(self.variant_overrides)
        merged.update(overrides or {})
        self.params = dataclasses.replace(CONFIG, **merged)
        super().__init__(*args, **kwargs)
        self.file_skipping = self.params.file_skipping
        self._frozen = False
        self._init_chisel_components()

    def _init_chisel_components(self):
        p = self.params
        self.profiler = LayoutProfiler(decay_factor=p.decay_factor)
        self.obj_config = ObjectiveConfig(alpha=p.objective_alpha, beta=p.objective_beta,
                                          gamma=p.objective_gamma)
        run_id = uuid.uuid4().hex[:12]
        self.metadata = MetadataLayer(metadata_path=f"/tmp/chisel_metadata_{run_id}.json")
        self.cache = CacheManager(max_size_bytes=p.budget_bytes)
        self.budget = BudgetManager(
            metadata_layer=self.metadata,
            max_budget_bytes=p.budget_bytes,
            spark=self.spark,
            cache_manager=self.cache,
            hysteresis_factor=p.utility_hysteresis_factor,
            min_cache_reserve_bytes=p.min_cache_reserve_bytes,
        )
        self.router = QueryRouter(self.metadata)

        sched_config = SchedulerConfig(
            trigger_mode=TriggerMode.PERIODIC,
            periodic_interval_seconds=p.scheduler_check_interval_queries,
            min_confidence=p.min_confidence_scheduler,
            min_score=p.min_score_scheduler,
            enable_background_thread=False,
        )
        self.scheduler = ReorganizationScheduler(
            rewriter=None,
            profiler=self.profiler,
            budget_manager=self.budget,
            config=sched_config,
            clock=self._virtual_clock,
        )
        self._virtual_time = 0.0
        self._raw_bytes = None

        self._trigger_config = SmartTriggerConfig(
            min_confidence=p.min_confidence_cluster,
            min_query_frequency=p.min_score_cluster,
            min_io_saving_bytes=p.min_io_saving_bytes,
            max_payback_queries=p.max_payback_queries,
            hysteresis_factor=p.utility_hysteresis_factor,
        )
        self._trigger_log = TriggerDecisionLog()

        # Measured per-query storage bytes (exponential moving averages),
        # used by cost_model="measured" and by pruning-factor calibration.
        self._raw_io_ema = {}
        self._layout_io_ema = {}
        self._layout_size_ratios = []        # written bytes / raw bytes per layout
        self._layout_utility_pending = {}

        self._async_enabled = p.async_reorg_enabled
        if self._async_enabled:
            self._reorg_queue = AsyncReorgQueue(
                execute_fn=self._execute_reorg_job,
                max_queue_depth=p.reorg_queue_depth,
            )
            self._reorg_queue.start()
        else:
            self._reorg_queue = None

        self._pending_reorg_columns: set = set()
        self._pending_lock = threading.Lock()
        self._all_reorg_events = []
        self._reorg_lock = threading.Lock()

    def _virtual_clock(self) -> float:
        return self._virtual_time

    # ------------------------------------------------------------------
    # Teardown
    # ------------------------------------------------------------------

    def teardown(self):
        if self._async_enabled and self._reorg_queue is not None:
            self._reorg_queue.stop(timeout=3600.0)
            # Only events not drained during the run (re-merging all of them
            # used to duplicate every reorg event at teardown).
            self._drain_async_events()
        super().teardown()
        for v in self.budget.validate_budget():
            logger.warning(f"[CHISEL] {v}")
        # Metrics are already summarized; the copies are not needed again.
        # Each ablation writes under its own prefix, so keeping them would
        # pile up ~30 GB over one ablation stage. CHISEL_KEEP_LAYOUTS=true keeps them.
        if os.getenv("CHISEL_KEEP_LAYOUTS", "false").lower() != "true":
            for path in list(self.metadata.get_all_layouts().keys()):
                _, key_prefix = split_s3a_path(path)
                delete_prefix(self.bucket, key_prefix)
                logger.info(f"[{self.name}] deleted layout copy {path}")

    # ------------------------------------------------------------------
    # Path / storage
    # ------------------------------------------------------------------

    def path_for(self, filter_column: str) -> str:
        return self.router.route_query(filter_column, self.raw_path)

    def storage_overhead_bytes(self) -> int:
        return self.budget.layout_bytes_used

    def cache_bytes_used(self) -> int:
        return self.budget.cache_bytes_used

    def _reorg_in_flight(self) -> bool:
        with self._pending_lock:
            return bool(self._pending_reorg_columns)

    # ------------------------------------------------------------------
    # Cache hit detection
    # ------------------------------------------------------------------

    def _query_is_cache_hit(self, query) -> bool:
        return self._cache_covers(query) and self.path_for(query.filter_column) == self.raw_path

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _raw_total_bytes(self) -> int:
        if self._raw_bytes is None:
            self._raw_bytes = prefix_size_bytes(self.bucket, self.raw_prefix)
        return self._raw_bytes

    def _snapshot_budget(self, action: str = "snapshot", **kwargs):
        snap = self.budget.snapshot(self._query_counter, action=action, **kwargs)
        self.budget_snapshots.append({
            "query_index": snap.query_index,
            "layout_bytes": snap.layout_bytes,
            "cache_bytes": snap.cache_bytes,
            "available_bytes": snap.free_bytes,
            "utilization": snap.utilization,
            "allocation_action": snap.allocation_action,
            "eviction_reason": snap.eviction_reason,
            "evicted_artifact_type": snap.evicted_artifact_type,
            "evicted_utility": snap.evicted_utility,
            "new_artifact_utility": snap.new_artifact_utility,
        })

    def _already_has_layout(self, column: str) -> bool:
        return any(
            info.get("sort_key") == column
            for info in self.metadata.get_all_layouts().values()
        )

    def _is_pending(self, column: str) -> bool:
        with self._pending_lock:
            return column in self._pending_reorg_columns

    def _mark_pending(self, column: str):
        with self._pending_lock:
            self._pending_reorg_columns.add(column)

    def _clear_pending(self, column: str):
        with self._pending_lock:
            self._pending_reorg_columns.discard(column)

    def _release_cache(self, column: str):
        df = self._cached_column_dfs.pop(column, None)
        self._cached_column_sets.pop(column, None)
        if df is not None:
            uncache(df)
        self.cache.invalidate(self.raw_path, column, WHOLE_TABLE_ROW_GROUP)

    def _cache_size(self, column: str) -> int:
        entry = self.cache.get_all_cached_entries().get((self.raw_path, column, WHOLE_TABLE_ROW_GROUP))
        return entry.size_bytes if entry else 0

    # ------------------------------------------------------------------
    # I/O estimates (shared by the cache and the layout decision, so the
    # benefits the budget manager ranks are all in bytes)
    # ------------------------------------------------------------------

    def _update_io_ema(self, record):
        b = record.get("storage_bytes_read")
        if b is None or record.get("concurrent_reorg"):
            return
        a = self.params.io_ema_alpha
        col = record["filter_column"]
        target = {"raw": self._raw_io_ema, "layout": self._layout_io_ema}.get(record["served_from"])
        if target is None:
            return
        target[col] = b if col not in target else (1 - a) * target[col] + a * b

    def _pruning_factor(self) -> float:
        p = self.params
        if p.cost_model == "measured" and p.calibrate_pruning_factor:
            ratios = [self._layout_io_ema[c] / self._raw_io_ema[c]
                      for c in self._layout_io_ema
                      if self._raw_io_ema.get(c, 0) > 0]
            if ratios:
                return min(1.0, max(1e-3, sum(ratios) / len(ratios)))
        return p.pruning_factor

    def _estimate_io(self, column: str):
        """(per-query bytes on the current source, per-query bytes on a
        layout sorted by `column`, selectivity-or-None)."""
        if self.params.cost_model == "measured" and self._raw_io_ema.get(column):
            cur = self._raw_io_ema[column]
            sel = None
        else:
            confidence = self.profiler.get_confidence(column)
            range_key = self.profiler.get_hottest_range(column)
            range_confidence = (
                self.profiler.get_range_confidence(column, range_key) if range_key else confidence
            )
            sel = max(0.01, min(1.0, confidence * range_confidence if range_confidence > 0 else confidence))
            cur = self._raw_total_bytes() * sel
        return int(cur), int(cur * self._pruning_factor()), sel

    def _layout_size_ratio(self) -> float:
        """Written/raw size of the layouts built so far (sorted copies
        compress differently per sort column); 1.1 before the first one."""
        if not self._layout_size_ratios:
            return 1.1
        return max(self._layout_size_ratios)

    def _enforce_budget_after_publish(self, new_path: str, column: str):
        """The reservation was an estimate. If the written layout overshot
        the budget, evict other artifacts (never the new layout) to restore
        the invariant."""
        if self.budget.current_used <= self.budget.max_budget:
            return
        ok = self.budget.request_allocation(
            0, artifact_type=ArtifactType.LAYOUT,
            incoming_utility=self._layout_utility_pending.get(column, 0.0),
            exclude_keys={new_path},
        )
        self._reconcile_cache_eviction()
        if not ok:
            logger.warning(f"[{self.name}] budget over by "
                           f"{self.budget.current_used - self.budget.max_budget} bytes after "
                           f"publishing {new_path}; nothing else could be evicted")

    def _window(self, column: str) -> int:
        return max(1, int(self.params.projected_future_queries * self.profiler.get_confidence(column)))

    # ------------------------------------------------------------------
    # Query loop hook
    # ------------------------------------------------------------------

    def on_query_complete(self, query, record):
        if self._frozen:
            record["reorg_event"] = False
            return

        self._update_io_ema(record)
        self.profiler.record_query_access(columns_filtered=[query.filter_column])
        self.profiler.apply_decay()
        self._query_counter += 1
        self._virtual_time += 1.0

        if self._async_enabled and self._reorg_queue:
            self._reorg_queue.increment_query_count()
            self._drain_async_events()

        record["hot_col_score"] = self.profiler.get_column_score(query.filter_column)
        record["profiler_confidence"] = self.profiler.get_confidence(query.filter_column)
        record["cache_state"] = {
            "cache_bytes_used": self.cache_bytes_used(),
            "columns_cached": list(self._cached_column_dfs.keys()),
        }
        record["budget_state"] = self.budget.get_budget_status()

        reorg_fired = False
        cache_mat_t0 = time.perf_counter()
        if self.enable_cache:
            self._maybe_cache(query, record)
        record["cache_materialization_latency_ms"] = (time.perf_counter() - cache_mat_t0) * 1000.0

        if (
            self.enable_sort
            and self.scheduler._should_check_now()
            and self.scheduler._has_sufficient_confidence_in_scope("", None)
        ):
            reorg_fired = self._maybe_reorganize(query.filter_column)

        record["reorg_event"] = reorg_fired
        if reorg_fired and self.freeze_after_first_reorg:
            self._frozen = True

    def _drain_async_events(self):
        """Pull completed events from the async queue into self.reorg_events."""
        if self._reorg_queue is None:
            return
        completed = self._reorg_queue.completed_events
        already_seen = len(self._all_reorg_events)
        for ev in completed[already_seen:]:
            self._merge_reorg_event(ev, query_index=self._query_counter)

    def _merge_reorg_event(self, ev: ReorgEvent, query_index: int):
        d = ev.to_dict()
        d["query_index"] = query_index
        with self._reorg_lock:
            self._all_reorg_events.append(d)
        self.reorg_events.append(d)
        if d.get("status") == "completed":
            self.reorg_overhead_events.append({
                "wall_seconds": d["background_duration_s"],
                "bytes_written": d["bytes_written"],
            })
            # The column's cache bridged the rewrite; the layout now replaces it.
            self._release_cache(ev.column)
            raw = self._raw_total_bytes()
            if raw > 0 and d["bytes_written"]:
                self._layout_size_ratios.append(d["bytes_written"] / raw)
            self._enforce_budget_after_publish(d["new_layout"], ev.column)
        self._clear_pending(ev.column)
        self._snapshot_budget(action="reorg_complete")

    # ------------------------------------------------------------------
    # Cache materialization
    # ------------------------------------------------------------------

    def _maybe_cache(self, query, record: dict):
        column = query.filter_column
        if self._cache_covers(query) or self._already_has_layout(column):
            return

        if not self.profiler.should_compact(
            column, min_confidence=self.params.min_confidence_compact,
            min_score=self.params.min_score_compact,
        ):
            return

        per_query_scan, _, _ = self._estimate_io(column)
        window = self._window(column)
        # Benefit in BYTES (I/O a cached copy avoids over the window), the same
        # unit as a layout's benefit. Previously the profiler score was used,
        # so caches and layouts were ranked in incomparable units.
        benefit_bytes = float(per_query_scan * window)

        if self._cache_fill_blocked(column, self.params.budget_bytes):
            return
        cached_df, real_bytes = self._materialize_cache(self.raw_path, query.needed_columns)
        incoming_utility = benefit_bytes / max(1, real_bytes)

        if not self.budget.request_allocation(
            real_bytes,
            artifact_type=ArtifactType.CACHE,
            incoming_utility=incoming_utility,
        ):
            uncache(cached_df)
            self._cache_rejected[column] = (real_bytes, self._query_counter)
            return
        self._cache_rejected.pop(column, None)

        self._release_cache(column)
        self.cache.populate(
            self.raw_path, column, WHOLE_TABLE_ROW_GROUP,
            size_bytes=real_bytes, benefit_score=benefit_bytes,
        )
        self._cached_column_dfs[column] = cached_df
        self._cached_column_sets[column] = query.needed_columns
        self._reconcile_cache_eviction()
        self._snapshot_budget(action="allocated_cache")

    # ------------------------------------------------------------------
    # Reorganization trigger
    # ------------------------------------------------------------------

    def _maybe_reorganize(self, hot_column: str) -> bool:
        """Utility gates (unless ablated) + amortized objective + budget.
        Returns True if a reorganization was started (async) or completed (sync)."""
        p = self.params
        if self._already_has_layout(hot_column) or self._is_pending(hot_column):
            return False

        if not self.profiler.should_cluster(
            hot_column, min_confidence=p.min_confidence_cluster, min_score=p.min_score_cluster,
        ):
            return False

        total_bytes = self._raw_total_bytes()
        confidence = self.profiler.get_confidence(hot_column)
        score = self.profiler.get_column_score(hot_column)
        per_query_scan, per_query_after, est_selectivity = self._estimate_io(hot_column)
        rewrite_cost = total_bytes * 2
        window = self._window(hot_column)
        per_query_saving = max(0, per_query_scan - per_query_after)

        util = compute_utility(
            confidence=confidence,
            query_score=score,
            per_query_current_io=per_query_scan,
            per_query_after_io=per_query_after,
            raw_bytes=total_bytes,
            cache_bytes=self.cache_bytes_used(),
            layout_bytes=self.budget.layout_bytes_used,
            rewrite_cost_bytes=rewrite_cost,
            cache_materialization_bytes=per_query_scan,
            projected_queries=window,
            config=self._trigger_config,
        )

        if self.use_smart_trigger:
            gates_ok, gate_reason = passes_trigger_gates(
                confidence=confidence,
                query_score=score,
                per_query_saving_bytes=per_query_saving,
                payback_queries=util.payback_queries,
                config=self._trigger_config,
            )
        else:
            gates_ok, gate_reason = True, "smart trigger disabled (ablation)"

        self._trigger_log.record(
            query_index=self._query_counter,
            column=hot_column,
            action="reorganize" if gates_ok else "skip",
            reason=gate_reason if gates_ok else f"gate failed: {gate_reason}",
            confidence=confidence,
            score=score,
            io_saving_estimate=float(per_query_saving),
            layout_size_bytes=total_bytes,
            rewrite_cost_bytes=rewrite_cost,
            cache_utility=util.cache_utility,
            layout_utility=util.layout_utility,
            budget_available=self.budget.get_budget_status()["available_bytes"],
            min_confidence_threshold=p.min_confidence_cluster,
            min_score_threshold=p.min_score_cluster,
        )

        if not gates_ok:
            logger.info(f"[{self.name}] smart trigger SKIP {hot_column}: {gate_reason}")
            return False

        candidate = LayoutCandidate(
            sort_column=hot_column,
            estimated_size_bytes=total_bytes,
            estimated_io_bytes=per_query_after * window,
            rewrite_cost_bytes=rewrite_cost,
        )
        should, j_before, j_after = should_reorganize(
            candidate,
            current_io_bytes=per_query_scan * window,
            current_storage_bytes=self.budget.current_used,
            config=self.obj_config,
        )
        if not should:
            logger.info(f"[{self.name}] objective SKIP {hot_column}: "
                        f"J_before={j_before:.0f}, J_after={j_after:.0f}")
            return False

        # Reserve the expected layout size (raw size x the written/raw ratio
        # of layouts built so far). The column's own cache entry is released
        # once the layout exists, so its bytes are netted out and it is
        # excluded from eviction (evicting it would count the same bytes twice).
        est_layout_bytes = int(total_bytes * self._layout_size_ratio())
        own_key = (self.raw_path, hot_column, WHOLE_TABLE_ROW_GROUP)
        net_bytes = max(0, est_layout_bytes - self._cache_size(hot_column))
        if not self.budget.request_allocation(
            net_bytes,
            artifact_type=ArtifactType.LAYOUT,
            incoming_utility=util.layout_utility,
            exclude_keys={own_key},
        ):
            logger.info(f"[{self.name}] budget SKIP {hot_column}: cannot free space")
            return False
        self._layout_utility_pending[hot_column] = util.layout_utility

        self._reconcile_cache_eviction()

        prefix = f"{self.work_prefix}/{self.prefix_tag}_{hot_column}"
        job = ReorgJob(
            hot_column=hot_column,
            raw_path=self.raw_path,
            output_prefix=prefix,
            estimated_size_bytes=total_bytes,
            estimated_io_saving_per_query=per_query_saving,
            confidence=confidence,
            window=window,
            j_before=j_before,
            j_after=j_after,
        )
        job.cost_model = p.cost_model
        job.pruning_factor = self._pruning_factor()
        job.est_selectivity = est_selectivity
        job.est_per_query_scan = per_query_scan

        self._mark_pending(hot_column)

        if self._async_enabled and self._reorg_queue is not None:
            # Async: keep the column's cache serving queries until the new
            # layout is published (released in _merge_reorg_event). It used to
            # be dropped here, so every query during a multi-minute rewrite
            # fell back to a full raw scan.
            if not self._reorg_queue.submit(job):
                self._clear_pending(hot_column)
                return False
            logger.info(f"[{self.name}] SUBMITTED async reorg for {hot_column} "
                        f"(query={self._query_counter}, confidence={confidence:.2f})")
            return True

        # Sync: free the column's cache memory for the rewrite itself.
        self._release_cache(hot_column)
        event = self._execute_reorg_job(job)
        if event:
            self._merge_reorg_event(event, query_index=self._query_counter)
            return event.status == "completed"
        self._clear_pending(hot_column)
        return False

    # ------------------------------------------------------------------
    # Rewrite (called synchronously, or by the AsyncReorgQueue worker)
    # ------------------------------------------------------------------

    def _execute_reorg_job(self, job: ReorgJob) -> ReorgEvent:
        start_time = time.time()
        prefix = job.output_prefix
        path = f"s3a://{self.bucket}/{prefix}"
        q_start = self._reorg_queue._snapshot_query_count() if self._reorg_queue else self._query_counter

        if prefix_exists(self.bucket, prefix):
            delete_prefix(self.bucket, prefix)

        bytes_read = 0
        bytes_written = 0
        try:
            s3a_before = self.s3a.snapshot()
            df = self.spark.read.parquet(job.raw_path)
            raw_bytes = self._raw_total_bytes()
            num_parts = _num_output_partitions(raw_bytes, self.params.num_output_partitions)
            write_sorted_layout(df, job.hot_column, path, num_parts, self.params.layout_row_group_bytes)
            write_s = time.time() - start_time
            bytes_written = prefix_size_bytes(self.bucket, prefix)
            # Storage bytes actually read by the rewrite (exact in sync mode).
            bytes_read = self.s3a.delta(s3a_before, self.s3a.snapshot()).bytes_read or raw_bytes

            # Zone maps of the new layout are part of publishing it.
            self._forget_path(path)
            if self.file_skipping:
                self.zone_maps.build(path)
            end_time = time.time()

            benefit_estimate = float(max(0.0, job.estimated_io_saving_per_query * job.window))
            self.metadata.register_layout(path, job.hot_column, bytes_written, benefit_estimate)

            q_end = self._reorg_queue._snapshot_query_count() if self._reorg_queue else self._query_counter
            payback = (
                int(raw_bytes * 2 / max(1, job.estimated_io_saving_per_query))
                if job.estimated_io_saving_per_query > 0 else None
            )
            event = ReorgEvent(
                column=job.hot_column,
                status="completed",
                submit_time=job.submit_time,
                start_time=start_time,
                end_time=end_time,
                background_duration_s=end_time - start_time,
                queries_during_reorg=max(0, q_end - q_start),
                old_layout=None,
                new_layout=path,
                bytes_read=bytes_read,
                bytes_written=bytes_written,
                row_groups_affected=-1,
                partitions_affected=num_parts,
                pct_dataset_rewritten=100.0,
                estimated_io_saving_total=benefit_estimate,
                estimated_payback_queries=payback,
            )
            extra = {
                "j_before": job.j_before,
                "j_after": job.j_after,
                "confidence": job.confidence,
                "window": job.window,
                "estimated_io_saving_per_query": job.estimated_io_saving_per_query,
                "estimated_per_query_scan": getattr(job, "est_per_query_scan", None),
                "estimated_selectivity": getattr(job, "est_selectivity", None),
                "pruning_factor_used": getattr(job, "pruning_factor", None),
                "cost_model": getattr(job, "cost_model", None),
                "estimated_payback_queries": payback,
                "rewrite_wall_time_s": event.background_duration_s,
                "write_wall_time_s": write_s,
            }
            orig_to_dict = event.to_dict

            def _patched_to_dict():
                d = orig_to_dict()
                d.update(extra)
                return d

            event.to_dict = _patched_to_dict
            logger.info(
                f"[{self.name}] reorg COMPLETED {job.hot_column}: "
                f"dur={event.background_duration_s:.1f}s, written={bytes_written / 1e6:.1f} MB, "
                f"queries_overlap={event.queries_during_reorg}"
            )
            return event

        except Exception as e:
            end_time = time.time()
            logger.error(f"[{self.name}] reorg FAILED {job.hot_column}: {str(e)[:300]}")
            try:
                delete_prefix(self.bucket, prefix)
            except Exception:
                pass
            q_end = self._reorg_queue._snapshot_query_count() if self._reorg_queue else self._query_counter
            return ReorgEvent(
                column=job.hot_column,
                status="failed",
                submit_time=job.submit_time,
                start_time=start_time,
                end_time=end_time,
                background_duration_s=end_time - start_time,
                queries_during_reorg=max(0, q_end - q_start),
                old_layout=None,
                new_layout=None,
                bytes_read=bytes_read,
                bytes_written=0,
                row_groups_affected=0,
                partitions_affected=0,
                pct_dataset_rewritten=0.0,
                estimated_io_saving_total=0.0,
                estimated_payback_queries=None,
                error=str(e)[:500],
            )

    # ------------------------------------------------------------------
    # Finalize
    # ------------------------------------------------------------------

    def finalize_metrics(self, settle_seconds: float = 1.0):
        if self._async_enabled and self._reorg_queue is not None:
            # Wait for in-flight rewrites so every event is in the summary
            # (they used to be drained at teardown, after summarize()).
            self._reorg_queue.stop(timeout=3600.0)
            self._drain_async_events()
        super().finalize_metrics(settle_seconds=settle_seconds)

    def get_trigger_log(self):
        return self._trigger_log.all_decisions()


# ---------------------------------------------------------------------------
# CHISEL ablation variants — each changes exactly one thing
# ---------------------------------------------------------------------------

_ONE_TB = 1024 ** 4


class ChiselNoCache(ChiselRunner):
    """No cache layer — only sorted-layout reorganization."""
    name = "chisel_no_cache"
    enable_cache = False
    prefix_tag = "chisel_nocache"


class ChiselNoSort(ChiselRunner):
    """No sorted-layout reorganization — only the cache."""
    name = "chisel_no_sort"
    enable_sort = False


class ChiselProfilerOnly(ChiselRunner):
    """Profiler runs, but no physical action (no cache, no layout)."""
    name = "chisel_profiler_only"
    enable_cache = False
    enable_sort = False


class ChiselNoBudget(ChiselRunner):
    """Unlimited budget: nothing is ever evicted."""
    name = "chisel_no_budget"
    variant_overrides = {"budget_bytes": _ONE_TB}
    prefix_tag = "chisel_nobudget"


class ChiselNoAdaptation(ChiselRunner):
    """Frozen after its first reorganization: no more profiling, caching or
    rewrites (a layout chosen online, then kept static)."""
    name = "chisel_no_adaptation"
    freeze_after_first_reorg = True
    prefix_tag = "chisel_noadapt"


class ChiselNoDecay(ChiselRunner):
    """Profiler without decay (lambda = 1): confidence is the all-time share
    of accesses, so a new hot column has to out-count the old one."""
    name = "chisel_no_decay"
    variant_overrides = {"decay_factor": 1.0}
    prefix_tag = "chisel_nodecay"


class ChiselNoAmortization(ChiselRunner):
    """Rewrite cost compared with a single query's saving (W = 1) — the
    original, un-amortized objective."""
    name = "chisel_no_amortization"
    variant_overrides = {"projected_future_queries": 1}
    prefix_tag = "chisel_noamort"


class ChiselNoFileSkipping(ChiselRunner):
    """Reads every file of the routed layout (row-group pruning only)."""
    name = "chisel_no_file_skipping"
    variant_overrides = {"file_skipping": False}
    prefix_tag = "chisel_noskip"


class ChiselNoSmartTrigger(ChiselRunner):
    """Only the amortized objective gates a rewrite (no utility/payback gates)."""
    name = "chisel_no_smart_trigger"
    use_smart_trigger = False
    prefix_tag = "chisel_notrig"


class ChiselNoIncrementalReorg(ChiselRunner):
    """Kept for backward compatibility only: CHISEL always rewrites the full
    table, so this is identical to the full system and is not part of the
    ablation set."""
    name = "chisel_no_incremental"


# Legacy names
ChiselNoHotColumnSort = ChiselNoSort
ChiselNoAdaptiveReorg = ChiselNoSort
ChiselNoCompaction = ChiselProfilerOnly
ChiselNoBudgetManager = ChiselNoBudget

ABLATION_RUNNERS = {
    cls.name: cls for cls in (
        ChiselNoCache, ChiselNoSort, ChiselProfilerOnly, ChiselNoBudget,
        ChiselNoAdaptation, ChiselNoDecay, ChiselNoAmortization,
        ChiselNoFileSkipping, ChiselNoSmartTrigger,
    )
}
DEFAULT_ABLATIONS = [
    "chisel_no_cache", "chisel_no_sort", "chisel_profiler_only", "chisel_no_budget",
    "chisel_no_adaptation", "chisel_no_decay", "chisel_no_amortization",
    "chisel_no_file_skipping",
]
