# src/__init__.py

from .budget_manager import BudgetManager, ArtifactType, BudgetSnapshot
from .cache_manager import CacheManager, CacheBackend, InMemoryCacheBackend, CacheEntry
from .metadata_layer import MetadataLayer
from .profiler import LayoutProfiler
from .query_router import QueryRouter
from .scheduler import ReorganizationScheduler, SchedulerConfig, TriggerMode, IngestionEvent
from .objective import ObjectiveConfig, LayoutCandidate, compute_objective, should_reorganize
from .config import CONFIG, ChiselConfig, load_config_from_env, get_config
from .logging_config import setup_logging, get_logger, log_with_context
from .reorg_queue import AsyncReorgQueue, ReorgJob, ReorgEvent, TriggerDecisionLog
from .smart_trigger import SmartTriggerConfig, compute_utility, passes_trigger_gates

# Lazy import for Rewriter (requires pyspark)
try:
    from .rewriter import Rewriter
except ImportError:
    Rewriter = None

__all__ = [
    # Budget
    "BudgetManager",
    "ArtifactType",
    "BudgetSnapshot",
    # Cache
    "CacheManager",
    "CacheBackend",
    "InMemoryCacheBackend",
    "CacheEntry",
    # Metadata / routing
    "MetadataLayer",
    "QueryRouter",
    # Profiler
    "LayoutProfiler",
    # Rewriter
    "Rewriter",
    # Scheduler
    "ReorganizationScheduler",
    "SchedulerConfig",
    "TriggerMode",
    "IngestionEvent",
    # Objective
    "ObjectiveConfig",
    "LayoutCandidate",
    "compute_objective",
    "should_reorganize",
    # Config
    "CONFIG",
    "ChiselConfig",
    "load_config_from_env",
    "get_config",
    # Logging
    "setup_logging",
    "get_logger",
    "log_with_context",
    # Async reorg
    "AsyncReorgQueue",
    "ReorgJob",
    "ReorgEvent",
    "TriggerDecisionLog",
    # Smart trigger
    "SmartTriggerConfig",
    "compute_utility",
    "passes_trigger_gates",
]