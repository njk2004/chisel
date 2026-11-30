import argparse
import logging

from common.spark_session import build_spark_session
from src.config import CONFIG, load_config_from_env
from src.logging_config import setup_logging, get_logger
from src import (
    BudgetManager,
    LayoutProfiler,
    MetadataLayer,
    QueryRouter,
    Rewriter,
    CacheManager,
    ReorganizationScheduler,
    SchedulerConfig,
    TriggerMode,
)

logger = get_logger(__name__)

# The old build_spark_session() here never set spark.jars.packages, so any
# s3a:// read failed with ClassNotFoundException: S3AFileSystem. It also
# ignored the path-style/SSL/credentials-provider settings MinIO needs.
# common.spark_session.build_spark_session() already does all of that.


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw-path", default="s3a://chisel/raw/airline_n124",
                        help="Raw dataset to tune (see data_gen/load_airline_dataset.py)")
    parser.add_argument("--output-base-path", default="s3a://chisel/work/optimized_layouts")
    args = parser.parse_args()

    config = load_config_from_env()
    setup_logging(config)

    logger.info("Initializing Spark Session")
    spark = build_spark_session("CHISEL_Tuning_Orchestrator")

    logger.info("Setting up CHISEL core components")
    metadata = MetadataLayer(metadata_path=config.metadata_path)
    cache_manager = CacheManager(max_size_bytes=config.cache_size_bytes)
    budget_manager = BudgetManager(
        metadata_layer=metadata,
        max_budget_bytes=config.budget_bytes,
        spark=spark,
        cache_manager=cache_manager,
    )
    profiler = LayoutProfiler.get_shared_instance(decay_factor=config.decay_factor)

    rewriter = Rewriter(
        spark=spark,
        profiler=profiler,
        budget_manager=budget_manager,
        metadata=metadata,
    )

    router = QueryRouter(metadata)

    scheduler_config = SchedulerConfig(
        trigger_mode=TriggerMode(config.scheduler_mode),
        periodic_interval_seconds=config.scheduler_interval_seconds,
        min_confidence=config.min_confidence_scheduler,
        min_score=config.min_score_scheduler,
        max_scope_age_seconds=config.scheduler_max_scope_age_seconds,
        enable_background_thread=config.scheduler_background,
        raw_path=args.raw_path,
        output_base_path=args.output_base_path,
    )
    scheduler = ReorganizationScheduler(rewriter, profiler, budget_manager, scheduler_config)
    scheduler.start()

    logger.info("Simulating Workload Feedback")
    for _ in range(15):
        profiler.record_query_access(["ArrDelay"])
    for _ in range(4):
        profiler.record_query_access(["DepDelay", "UniqueCarrier"])

    hottest_col = profiler.get_hottest_column()
    logger.info("Profiler identified hottest column", extra={"column": hottest_col})

    logger.info("Triggering the Tuning Loop")
    raw_data_path = args.raw_path
    output_base_path = args.output_base_path
    selected_path = router.route_query("ArrDelay", raw_data_path)
    logger.info("Query router selected path", extra={"filter_column": "ArrDelay", "selected_path": selected_path})

    try:
        created = rewriter.run_tuning_loop(raw_data_path, output_base_path)
        logger.info("Tuning loop finished", extra={"layout_created": created})
    except Exception:
        logger.exception("Tuning loop failed")
        scheduler.stop()
        spark.stop()
        raise SystemExit(1)

    scheduler.stop()
    spark.stop()
    logger.info("CHISEL orchestration completed")


if __name__ == "__main__":
    main()