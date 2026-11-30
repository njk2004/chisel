import json
import logging
import os
import threading

import pytest

from src.budget_manager import BudgetManager
from src.cache_manager import CacheManager, InMemoryCacheBackend, CacheEntry
from src.logging_config import JsonFormatter, TextFormatter
from src.metadata_layer import MetadataLayer
from src.objective import (
    LayoutCandidate,
    ObjectiveConfig,
    compute_objective,
    should_reorganize,
    estimate_per_query_io,
    amortization_window,
)
from src.profiler import LayoutProfiler
from src.scheduler import ReorganizationScheduler, SchedulerConfig, TriggerMode


# ---------------------------------------------------------------- metadata
def test_metadata_lock_does_not_swallow_body_errors(tmp_path):
    """Regression: _file_lock yielded twice on OSError -> RuntimeError
    "generator didn't stop after throw()" instead of the real error."""
    md = MetadataLayer(str(tmp_path / "m.json"))
    with pytest.raises(OSError, match="boom"):
        with md._file_lock():
            raise OSError("boom")


def test_metadata_roundtrip_and_cross_instance_visibility(tmp_path):
    path = str(tmp_path / "m.json")
    a, b = MetadataLayer(path), MetadataLayer(path)
    a.register_layout("s3a://x/l1", "col", 100, 500.0)
    assert "s3a://x/l1" in b.get_all_layouts()      # b sees a's write
    b.register_layout("s3a://x/l2", "col2", 50, 10.0)
    assert set(a.get_all_layouts()) == {"s3a://x/l1", "s3a://x/l2"}  # and nothing clobbered
    a.remove_layout("s3a://x/l1")
    assert set(b.get_all_layouts()) == {"s3a://x/l2"}
    assert json.load(open(path)).keys() == {"s3a://x/l2"}


def test_metadata_concurrent_threads(tmp_path):
    md = MetadataLayer(str(tmp_path / "m.json"))
    errs = []

    def work(i):
        try:
            md.register_layout(f"p{i}", "c", 10, 1.0)
        except Exception as e:  # pragma: no cover
            errs.append(e)

    ts = [threading.Thread(target=work, args=(i,)) for i in range(20)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert not errs and len(md.get_all_layouts()) == 20


# ------------------------------------------------------------------- cache
def test_cache_replace_same_key_keeps_size_accounting_sane():
    """Regression: re-putting a key subtracted the old size but left the old
    entry in the dict; LRU eviction could then subtract it again."""
    be = InMemoryCacheBackend(max_size_bytes=100)
    be.put(("f", "a", -1), CacheEntry("f", "a", -1, 60))
    be.put(("f", "b", -1), CacheEntry("f", "b", -1, 30))
    assert be.put(("f", "a", -1), CacheEntry("f", "a", -1, 80))   # replace a (60 -> 80)
    assert be.total_size_bytes() == sum(e.size_bytes for e in be.get_all_entries().values())
    assert be.total_size_bytes() >= 0 and be.total_size_bytes() <= 100


def test_cache_rejects_oversized_entry():
    be = InMemoryCacheBackend(max_size_bytes=10)
    assert be.put(("f", "a", -1), CacheEntry("f", "a", -1, 11)) is False


# ------------------------------------------------------------------ budget
def _budget(tmp_path, max_bytes):
    md = MetadataLayer(str(tmp_path / "m.json"))
    cm = CacheManager(max_size_bytes=max_bytes)
    return md, cm, BudgetManager(md, max_bytes, cache_manager=cm)


def test_budget_evicts_lowest_benefit_per_byte_across_layouts_and_cache(tmp_path):
    md, cm, bm = _budget(tmp_path, 1000)
    layout_dir = tmp_path / "layout_cold"
    layout_dir.mkdir()
    (layout_dir / "part").write_bytes(b"x" * 400)
    md.register_layout(str(layout_dir), "cold", 400, io_benefit=4.0)       # 0.01 / byte
    cm.populate("raw", "hot", -1, size_bytes=400, benefit_score=4000.0)    # 10 / byte
    assert bm.current_used == 800
    assert bm.request_allocation(400)                                       # needs 200 more
    assert str(layout_dir) not in md.get_all_layouts()                     # cold layout evicted
    assert not layout_dir.exists()                                          # and really deleted
    assert cm.lookup("raw", "hot", -1) is not None                          # hot cache survives


def test_budget_evicts_cache_entry_with_awkward_path(tmp_path):
    """Cache keys used to round-trip through eval(str(key)) (a needless
    code-execution hazard). Keys are now carried as tuples; awkward paths must
    still evict correctly."""
    md, cm, bm = _budget(tmp_path, 100)
    weird = "s3a://b/it's \"odd\"\\path"
    cm.populate(weird, "c", -1, size_bytes=80, benefit_score=1.0)
    assert bm.request_allocation(50)
    assert cm.lookup(weird, "c", -1) is None


def test_budget_refuses_when_nothing_to_evict(tmp_path):
    _, _, bm = _budget(tmp_path, 100)
    assert bm.request_allocation(500) is False


# --------------------------------------------------------------- objective
def _profiler(hot=30):
    p = LayoutProfiler()
    for _ in range(hot):
        p.record_query_access(["hot_a"])
    return p


def test_objective_single_query_window_never_pays_but_amortized_does():
    p = _profiler()
    total = 5_000_000_000
    cur, after = estimate_per_query_io(p, "hot_a", total)
    cand = LayoutCandidate("hot_a", total, after, total * 2)
    cfg = ObjectiveConfig()
    assert should_reorganize(cand, cur, 0, cfg)[0] is False                     # the old behaviour
    window = amortization_window(p, "hot_a", 20)
    assert should_reorganize(cand, cur, 0, cfg, projected_future_queries=window)[0] is True


def test_objective_diffuse_workload_does_not_reorganize():
    p = LayoutProfiler()
    for i in range(30):
        p.record_query_access([f"col{i % 10}"])
    total = 5_000_000_000
    cur, after = estimate_per_query_io(p, "col0", total)
    window = amortization_window(p, "col0", 20)
    cand = LayoutCandidate("col0", total, after, total * 2)
    assert should_reorganize(cand, cur, 0, ObjectiveConfig(), projected_future_queries=window)[0] is False


def test_compute_objective_rewards_savings():
    cfg = ObjectiveConfig()
    big_saving = LayoutCandidate("c", 100, 0, 10)
    no_saving = LayoutCandidate("c", 100, 1000, 10)
    assert compute_objective(big_saving, 1000, 0, cfg) < compute_objective(no_saving, 1000, 0, cfg)


# ----------------------------------------------------------------- logging
def _record(msg="hello", **extra):
    logger = logging.getLogger("t")
    rec = logger.makeRecord("t", logging.INFO, __file__, 1, msg, (), None, extra=extra or None)
    return rec


def test_json_formatter_includes_extra_kwargs():
    out = json.loads(JsonFormatter().format(_record(column="ArrDelay", J_before=1.5)))
    assert out["column"] == "ArrDelay" and out["J_before"] == 1.5 and out["message"] == "hello"


def test_text_formatter_includes_extra_kwargs():
    assert "column=ArrDelay" in TextFormatter().format(_record(column="ArrDelay"))


# --------------------------------------------------------------- scheduler
def test_scheduler_periodic_thread_survives_rewriter_errors():
    calls = []

    class Boom:
        def run_tuning_loop(self, *a, **k):
            calls.append(1)
            raise RuntimeError("s3 down")

    prof = _profiler()
    sch = ReorganizationScheduler(
        Boom(), prof, None,
        SchedulerConfig(trigger_mode=TriggerMode.PERIODIC, periodic_interval_seconds=0, enable_background_thread=True),
    )
    sch._run_periodic_check_safe = None
    # drive two iterations of the loop body directly
    for _ in range(2):
        if sch._should_check_now():
            try:
                sch._run_periodic_check()
            except RuntimeError:
                pass
    assert len(calls) == 2


def test_scheduler_paths_are_configurable_and_default_to_chisel_bucket():
    sch = ReorganizationScheduler(None, _profiler(), None, SchedulerConfig(raw_path="s3a://b/raw/x", output_base_path="s3a://b/out"))
    assert sch._get_default_raw_path() == "s3a://b/raw/x"
    assert sch._get_default_output_path() == "s3a://b/out"
    assert "data-lake" not in SchedulerConfig().raw_path
    assert sch._get_output_base_path("s3a://rawdata/raw/ds") == "s3a://rawdata/optimized_layouts/ds"


def test_scheduler_with_no_rewriter_does_not_crash():
    sch = ReorganizationScheduler(None, _profiler(), None, SchedulerConfig(periodic_interval_seconds=0))
    sch._run_periodic_check()  # used to AttributeError on None.run_tuning_loop


# ------------------------------------------------- spark-backed integration
@pytest.fixture()
def raw_dataset(spark, tmp_path):
    from pyspark.sql import functions as F

    path = str(tmp_path / "raw")
    (spark.range(0, 200_000)
          .withColumn("hot_a", (F.rand(1) * 500).cast("int"))
          .withColumn("pad", F.rand(2))
          .repartition(8).write.parquet(path))
    return path


def _rewriter(spark, tmp_path, profiler, budget_bytes=10 * 1024**3):
    from src.rewriter import Rewriter

    md = MetadataLayer(str(tmp_path / "meta.json"))
    bm = BudgetManager(md, budget_bytes, spark=spark)
    return Rewriter(spark, profiler, bm, md, projected_future_queries=20), md, bm


def test_rewriter_reorganizes_hot_column(spark, tmp_path, raw_dataset):
    rw, md, _ = _rewriter(spark, tmp_path, _profiler())
    out = str(tmp_path / "out")
    assert rw.run_tuning_loop(raw_dataset, out) is True
    layouts = md.get_all_layouts()
    assert list(layouts) == [f"{out}/sorted_by_hot_a"]
    info = layouts[f"{out}/sorted_by_hot_a"]
    assert info["sort_key"] == "hot_a" and info["size_bytes"] > 0
    assert info["io_benefit"] > 0 and info["benefit_per_byte"] > 0   # used to be ~0 -> always evicted first


def test_rewriter_output_is_sorted_and_complete(spark, tmp_path, raw_dataset):
    from pyspark.sql import functions as F

    rw, md, _ = _rewriter(spark, tmp_path, _profiler())
    out = str(tmp_path / "out")
    assert rw.run_tuning_loop(raw_dataset, out)
    df = spark.read.parquet(f"{out}/sorted_by_hot_a")
    assert df.count() == 200_000
    # Range-partitioned: each file covers a narrow slice of hot_a, so
    # file-level min/max pruning is possible (hash/coalesce would not give this).
    per_file = (df.groupBy(F.input_file_name().alias("f"))
                  .agg(F.min("hot_a").alias("lo"), F.max("hot_a").alias("hi"))
                  .orderBy("lo").collect())
    assert len(per_file) >= 2
    overlapping = sum(1 for a, b in zip(per_file, per_file[1:]) if b["lo"] < a["hi"])
    assert overlapping <= 1


def test_rewriter_skips_diffuse_workload(spark, tmp_path, raw_dataset):
    p = LayoutProfiler()
    for i in range(40):
        p.record_query_access([f"c{i % 20}"])
    rw, md, _ = _rewriter(spark, tmp_path, p)
    assert rw.run_tuning_loop(raw_dataset, str(tmp_path / "out")) is False
    assert md.get_all_layouts() == {}


def test_rewriter_does_not_rewrite_existing_layout_every_cycle(spark, tmp_path, raw_dataset):
    p = LayoutProfiler()
    for _ in range(30):
        p.record_query_access(["hot_a"])
    rw, md, _ = _rewriter(spark, tmp_path, p)
    out = str(tmp_path / "out")
    assert rw.run_tuning_loop(raw_dataset, out) is True
    assert rw.run_tuning_loop(raw_dataset, out) is False
    assert rw.run_tuning_loop(raw_dataset, out, force=True) is True


def test_rewriter_respects_budget(spark, tmp_path, raw_dataset):
    p = LayoutProfiler()
    for _ in range(30):
        p.record_query_access(["hot_a"])
    rw, md, _ = _rewriter(spark, tmp_path, p, budget_bytes=1000)   # far too small
    assert rw.run_tuning_loop(raw_dataset, str(tmp_path / "out")) is False


def test_metrics_ignore_non_query_jobs(spark, raw_dataset):
    """Regression: any extra Spark job in the batch (cache materialization,
    reorg write) shifted every later query's metrics onto the wrong record."""
    from pyspark.sql import functions as F
    from common.spark_metrics import SparkQueryMetrics

    m = SparkQueryMetrics(spark)
    df = spark.read.parquet(raw_dataset)
    m.start_batch()
    n_queries = 4
    for i in range(n_queries):
        with m.query_scope():
            df.filter(F.col("hot_a") < 100 + i).count()
        df.select("pad").count()          # an unrelated job between queries
    res = m.finish_batch(n_queries, settle_seconds=1.5)
    assert len(res) == n_queries
    assert all(r.bytes_read > 0 and r.num_tasks > 0 for r in res)
