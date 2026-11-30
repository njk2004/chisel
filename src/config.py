import os
from dataclasses import dataclass, field
from typing import Optional


@dataclass
class ChiselConfig:
    # ---------------------------------------------------------------
    # Budget
    # ---------------------------------------------------------------
    budget_bytes: int = 8 * 1024 * 1024 * 1024   # 8 GiB default (was 1 GiB)

    # ---------------------------------------------------------------
    # Profiler
    # ---------------------------------------------------------------
    decay_factor: float = 0.9

    # ---------------------------------------------------------------
    # Compaction / cache thresholds
    # ---------------------------------------------------------------
    min_confidence_compact: float = 0.15
    min_score_compact: float = 1.0

    # ---------------------------------------------------------------
    # Cluster / sort-layout thresholds
    # ---------------------------------------------------------------
    min_confidence_cluster: float = 0.20
    min_score_cluster: float = 2.0

    # ---------------------------------------------------------------
    # Scheduler
    # ---------------------------------------------------------------
    min_confidence_scheduler: float = 0.15
    min_score_scheduler: float = 1.0
    scheduler_mode: str = "periodic"
    scheduler_interval_seconds: int = 3600
    scheduler_background: bool = True
    scheduler_max_scope_age_seconds: int = 86400
    # Check for hot columns every N queries (batch-mode trigger cadence)
    scheduler_check_interval_queries: int = 5

    # ---------------------------------------------------------------
    # Objective function weights
    # ---------------------------------------------------------------
    objective_alpha: float = 1.0
    objective_beta: float = 1.0
    objective_gamma: float = 1.0

    # Amortization window — future queries over which rewrite cost is
    # amortized. A value of 20 means CHISEL expects at least 20 queries
    # on the hot column before the workload shifts again.
    projected_future_queries: int = 20

    # ---------------------------------------------------------------
    # Smart trigger thresholds (requirement 3)
    # ---------------------------------------------------------------
    # Minimum per-query I/O saving (bytes) to justify reorganization
    min_io_saving_bytes: int = 512 * 1024        # 512 KB
    # Maximum payback period (queries) to accept a reorganization
    max_payback_queries: int = 500
    # Hysteresis: layout_utility must beat cache_utility by this factor
    # to displace cache objects. Prevents flip-flopping between cache
    # and layout when their utilities are close.
    utility_hysteresis_factor: float = 1.2
    # Minimum cache bytes to preserve even when layouts want the space.
    # 0 = no minimum reservation (original behavior).
    min_cache_reserve_bytes: int = 0

    # ---------------------------------------------------------------
    # Asynchronous reorganization (requirement 1)
    # ---------------------------------------------------------------
    # Run the dataset rewrite in a background thread so query execution
    # is not blocked. Set to False to use synchronous mode (original
    # behavior, useful for debugging or ablation studies).
    async_reorg_enabled: bool = True
    # Maximum pending reorg jobs before new jobs are dropped.
    reorg_queue_depth: int = 4

    # ---------------------------------------------------------------
    # Incremental reorganization (requirement 2)
    # ---------------------------------------------------------------
    # If True, attempt to rewrite only affected row-groups/partitions
    # instead of the full dataset. Falls back to full rewrite if the
    # storage layer does not expose partition-level rewrites.
    incremental_reorg_enabled: bool = True
    # Maximum fraction (0..1) of the dataset to rewrite in one pass.
    # 1.0 = full rewrite (original behavior).
    max_rewrite_fraction: float = 1.0
    # Number of output partitions per reorg pass (overrides auto-sizing
    # if > 0). 0 = auto-size based on raw dataset size.
    num_output_partitions: int = 0
    # Parquet row-group size (bytes) for every rewritten layout (static and
    # CHISEL alike). 0 = Parquet default (128 MiB).
    layout_row_group_bytes: int = 0

    # ---------------------------------------------------------------
    # File-level data skipping (per-file min/max from Parquet footers),
    # applied identically to every runner.
    # ---------------------------------------------------------------
    file_skipping: bool = True

    # ---------------------------------------------------------------
    # Reorganization cost model
    # ---------------------------------------------------------------
    # "profiler": paper Eq. (4)-(7): per-query I/O = p_c * r_c * D.
    # "measured": per-query I/O = moving average of the storage bytes the
    #             column's queries actually read (S3A counters); I/O after
    #             the rewrite = pruning_factor * that, with pruning_factor
    #             re-calibrated from layouts CHISEL has already built.
    cost_model: str = "profiler"
    pruning_factor: float = 0.3
    calibrate_pruning_factor: bool = True
    io_ema_alpha: float = 0.3

    # ---------------------------------------------------------------
    # Pixels-style baseline
    # ---------------------------------------------------------------
    # Independent cache budget for the Pixels-style runner. This is
    # intentionally NOT the same as budget_bytes — the point of the
    # baseline is that it has an ISOLATED budget (no joint allocator).
    pixels_cache_budget_bytes: int = 1024 * 1024 * 1024   # 1 GiB

    # ---------------------------------------------------------------
    # Misc
    # ---------------------------------------------------------------
    cache_size_bytes: int = 100 * 1024 * 1024    # 100 MB (legacy field)
    metadata_path: str = "metadata.json"
    s3_endpoint: Optional[str] = None
    s3_access_key: Optional[str] = None
    s3_secret_key: Optional[str] = None
    s3_path_style_access: bool = True
    log_level: str = "INFO"
    log_format: str = "json"

    # ---------------------------------------------------------------
    # Reproducibility (requirement 13)
    # ---------------------------------------------------------------
    random_seed: int = 42


def load_config_from_env() -> "ChiselConfig":
    return ChiselConfig(
        budget_bytes=int(os.getenv("CHISEL_BUDGET_BYTES", str(8 * 1024 * 1024 * 1024))),
        decay_factor=float(os.getenv("CHISEL_DECAY_FACTOR", "0.9")),
        min_confidence_compact=float(os.getenv("CHISEL_MIN_CONFIDENCE_COMPACT", "0.15")),
        min_score_compact=float(os.getenv("CHISEL_MIN_SCORE_COMPACT", "1.0")),
        min_confidence_cluster=float(os.getenv("CHISEL_MIN_CONFIDENCE_CLUSTER", "0.20")),
        min_score_cluster=float(os.getenv("CHISEL_MIN_SCORE_CLUSTER", "2.0")),
        min_confidence_scheduler=float(os.getenv("CHISEL_SCHEDULER_MIN_CONFIDENCE", "0.15")),
        min_score_scheduler=float(os.getenv("CHISEL_SCHEDULER_MIN_SCORE", "1.0")),
        scheduler_mode=os.getenv("CHISEL_SCHEDULER_MODE", "periodic"),
        scheduler_interval_seconds=int(os.getenv("CHISEL_SCHEDULER_INTERVAL", "3600")),
        scheduler_background=os.getenv("CHISEL_SCHEDULER_BACKGROUND", "true").lower() == "true",
        scheduler_max_scope_age_seconds=int(os.getenv("CHISEL_SCHEDULER_MAX_SCOPE_AGE", "86400")),
        objective_alpha=float(os.getenv("CHISEL_ALPHA", "1.0")),
        objective_beta=float(os.getenv("CHISEL_BETA", "1.0")),
        objective_gamma=float(os.getenv("CHISEL_GAMMA", "1.0")),
        projected_future_queries=int(os.getenv("CHISEL_PROJECTED_FUTURE_QUERIES", "20")),
        scheduler_check_interval_queries=int(os.getenv("CHISEL_SCHEDULER_CHECK_INTERVAL_QUERIES", "5")),
        min_io_saving_bytes=int(os.getenv("CHISEL_MIN_IO_SAVING_BYTES", str(512 * 1024))),
        max_payback_queries=int(os.getenv("CHISEL_MAX_PAYBACK_QUERIES", "500")),
        utility_hysteresis_factor=float(os.getenv("CHISEL_UTILITY_HYSTERESIS", "1.2")),
        min_cache_reserve_bytes=int(os.getenv("CHISEL_MIN_CACHE_RESERVE_BYTES", "0")),
        async_reorg_enabled=os.getenv("CHISEL_ASYNC_REORG", "true").lower() == "true",
        reorg_queue_depth=int(os.getenv("CHISEL_REORG_QUEUE_DEPTH", "4")),
        incremental_reorg_enabled=os.getenv("CHISEL_INCREMENTAL_REORG", "true").lower() == "true",
        max_rewrite_fraction=float(os.getenv("CHISEL_MAX_REWRITE_FRACTION", "1.0")),
        num_output_partitions=int(os.getenv("CHISEL_NUM_OUTPUT_PARTITIONS", "0")),
        layout_row_group_bytes=int(os.getenv("CHISEL_LAYOUT_ROW_GROUP_BYTES", "0")),
        file_skipping=os.getenv("CHISEL_FILE_SKIPPING", "true").lower() == "true",
        cost_model=os.getenv("CHISEL_COST_MODEL", "profiler").lower(),
        pruning_factor=float(os.getenv("CHISEL_PRUNING_FACTOR", "0.3")),
        calibrate_pruning_factor=os.getenv("CHISEL_CALIBRATE_PRUNING", "true").lower() == "true",
        io_ema_alpha=float(os.getenv("CHISEL_IO_EMA_ALPHA", "0.3")),
        pixels_cache_budget_bytes=int(os.getenv("CHISEL_PIXELS_CACHE_BUDGET_BYTES", str(1024 * 1024 * 1024))),
        metadata_path=os.getenv("CHISEL_METADATA_PATH", "metadata.json"),
        cache_size_bytes=int(os.getenv("CHISEL_CACHE_SIZE_BYTES", "104857600")),
        s3_endpoint=os.getenv("CHISEL_S3_ENDPOINT"),
        s3_access_key=os.getenv("CHISEL_S3_ACCESS_KEY"),
        s3_secret_key=os.getenv("CHISEL_S3_SECRET_KEY"),
        s3_path_style_access=os.getenv("CHISEL_S3_PATH_STYLE", "true").lower() == "true",
        log_level=os.getenv("CHISEL_LOG_LEVEL", "INFO"),
        log_format=os.getenv("CHISEL_LOG_FORMAT", "json"),
        random_seed=int(os.getenv("CHISEL_RANDOM_SEED", "42")),
    )


def load_config_from_file(config_path: str) -> "ChiselConfig":
    import json
    with open(config_path, "r") as f:
        data = json.load(f)
    return ChiselConfig(**data)


def get_config(config_path: Optional[str] = None) -> ChiselConfig:
    if config_path and os.path.exists(config_path):
        return load_config_from_file(config_path)
    return load_config_from_env()


CONFIG = get_config()