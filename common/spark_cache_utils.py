"""
Measures real memory bytes used by a Spark-cached/persisted DataFrame, via
Spark's own RDD storage info — not an estimate. Used to bookkeep CHISEL's
and the Pixels-style baseline's column caches with real sizes.

Scope note (state this in the paper): the src/cache_manager.py CacheEntry
model is keyed at (file_path, column, row_group_id) — i.e., designed for
row-group-granular column-chunk caching, matching how Pixels itself caches.
Spark's DataFrame API doesn't expose row-group-level cache control without
a custom reader/DataSource integration (out of scope here — this is
exactly the "Concurrent/streaming ingestion" and fine-grained-caching work
your own Risk Mitigation section scopes as a follow-on extension). This eval
approximates it one level coarser: caching a whole column's values for the
whole table (row_group_id is always recorded as -1, meaning "whole table"),
not per individual row group. The CacheManager/BudgetManager bookkeeping,
eviction policy, and joint-budget accounting are all real and exercised as
designed; only the granularity of what's cached is coarser than the full
row-group-level design.
"""
from pyspark.sql import DataFrame


def get_rdd_cached_bytes(spark) -> int:
    """Total real memory bytes currently used by ALL cached RDDs in this
    Spark session, as reported by Spark's own status tracker."""
    try:
        infos = spark.sparkContext._jsc.sc().getRDDStorageInfo()
        total = 0
        for i in range(len(infos)):
            info = infos[i]
            # DataFrame.cache() is MEMORY_AND_DISK: a multi-column cache that
            # does not fit in the heap spills, and that spill is still cache.
            total += info.memSize() + info.diskSize()
        return total
    except Exception:
        return 0


def cache_column(spark, base_df: DataFrame, column):
    """Caches the given column(s) (projected, not the whole row) and forces
    materialization so the real memory cost is paid now, not lazily later
    mid-query (which would corrupt that query's latency measurement).
    `column` may be one name or a list of names (filter + payload columns).
    Returns (cached_df, real_bytes_added, wall_seconds)."""
    import time

    columns = [column] if isinstance(column, str) else sorted(column)
    before = get_rdd_cached_bytes(spark)
    t0 = time.perf_counter()
    cached_df = base_df.select(*columns).cache()
    cached_df.count()  # force materialization now
    wall_seconds = time.perf_counter() - t0
    after = get_rdd_cached_bytes(spark)
    return cached_df, max(0, after - before), wall_seconds


def uncache(df: DataFrame):
    try:
        df.unpersist(blocking=True)
    except Exception:
        pass
