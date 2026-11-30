import threading
import time
import logging
from dataclasses import dataclass, field
from typing import Callable, Optional, Dict, Any
from enum import Enum

logger = logging.getLogger(__name__)


class TriggerMode(Enum):
    INGEST_SYNCHRONIZED = "ingest_synchronized"
    PERIODIC = "periodic"


@dataclass
class IngestionEvent:
    path: str
    timestamp: float
    partition_filter: Optional[Dict[str, str]] = None
    size_bytes: int = 0
    num_files: int = 0


@dataclass
class SchedulerConfig:
    trigger_mode: TriggerMode = TriggerMode.PERIODIC
    periodic_interval_seconds: int = 3600
    min_confidence: float = 0.15
    min_score: float = 1.0
    max_scope_age_seconds: int = 86400
    enable_background_thread: bool = True
    # Where the periodic background check reads from / writes to. These used
    # to be hard-coded to a "data-lake" bucket that this project never creates
    # (everything else uses the "chisel" bucket), so the background thread
    # could only ever fail.
    raw_path: str = "s3a://chisel/raw/ingest_order"
    output_base_path: str = "s3a://chisel/work/optimized_layouts"


class ReorganizationScheduler:
    def __init__(
        self,
        rewriter,
        profiler,
        budget_manager,
        config: SchedulerConfig = None,
        clock: Callable[[], float] = None,
    ):
        self.rewriter = rewriter
        self.profiler = profiler
        self.budget_manager = budget_manager
        self.config = config or SchedulerConfig()
        self.clock = clock or time.time

        self._ingestion_events: list[IngestionEvent] = []
        self._lock = threading.RLock()
        self._background_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._last_periodic_run = 0.0

    def on_data_ingested(
        self,
        path: str,
        partition_filter: Optional[Dict[str, str]] = None,
        size_bytes: int = 0,
        num_files: int = 0,
    ):
        if self.config.trigger_mode != TriggerMode.INGEST_SYNCHRONIZED:
            logger.debug("Ingest event received but scheduler is in periodic mode, ignoring")
            return

        event = IngestionEvent(
            path=path,
            timestamp=self.clock(),
            partition_filter=partition_filter,
            size_bytes=size_bytes,
            num_files=num_files,
        )

        with self._lock:
            self._ingestion_events.append(event)
            self._prune_old_events()

        logger.info(f"Received ingestion event: path={path}, size={size_bytes} bytes")
        self._maybe_trigger_reorganization(event)

    def _prune_old_events(self):
        cutoff = self.clock() - self.config.max_scope_age_seconds
        self._ingestion_events = [e for e in self._ingestion_events if e.timestamp > cutoff]

    def _maybe_trigger_reorganization(self, event: IngestionEvent):
        if not self._should_check_now():
            return

        scope_path = event.path
        partition_filter = event.partition_filter

        if not self._has_sufficient_confidence_in_scope(scope_path, partition_filter):
            logger.info(f"Insufficient confidence in scope {scope_path}, skipping reorganization")
            return

        if self.rewriter is None:
            logger.warning("No rewriter attached to scheduler; skipping reorganization")
            return

        logger.info(f"Triggering reorganization for scope: {scope_path}")
        self.rewriter.run_tuning_loop(scope_path, self._get_output_base_path(scope_path))

    def _should_check_now(self) -> bool:
        if self.config.trigger_mode == TriggerMode.PERIODIC:
            with self._lock:
                now = self.clock()
                if now - self._last_periodic_run >= self.config.periodic_interval_seconds:
                    self._last_periodic_run = now
                    return True
                return False
        return True

    def _has_sufficient_confidence_in_scope(self, path: str, partition_filter: Optional[Dict[str, str]]) -> bool:
        hot_column = self.profiler.get_hottest_column()
        if not hot_column:
            return False

        score = self.profiler.get_column_score(hot_column)
        confidence = self.profiler.get_confidence(hot_column)

        return score >= self.config.min_score and confidence >= self.config.min_confidence

    def _get_output_base_path(self, input_path: str) -> str:
        # Replace only the "/raw/" path segment, not every "raw" substring
        # (a bucket or dataset called e.g. "rawdata" used to be mangled too).
        if "/raw/" in input_path:
            return input_path.replace("/raw/", "/optimized_layouts/", 1)
        return input_path.rstrip("/") + "_optimized"

    def start(self):
        if self.config.enable_background_thread and self.config.trigger_mode == TriggerMode.PERIODIC:
            self._stop_event.clear()
            self._background_thread = threading.Thread(target=self._periodic_loop, daemon=True)
            self._background_thread.start()
            logger.info("Scheduler background thread started")

    def stop(self):
        self._stop_event.set()
        if self._background_thread:
            self._background_thread.join(timeout=5.0)
            logger.info("Scheduler background thread stopped")

    def _periodic_loop(self):
        while not self._stop_event.is_set():
            self._stop_event.wait(timeout=min(60, self.config.periodic_interval_seconds))
            if self._stop_event.is_set():
                break

            if self._should_check_now():
                try:
                    self._run_periodic_check()
                except Exception:
                    # An uncaught error here used to kill the daemon thread
                    # silently, and the scheduler would never fire again.
                    logger.exception("Periodic reorganization check failed; will retry next interval")

    def _run_periodic_check(self):
        hot_column = self.profiler.get_hottest_column()
        if not hot_column:
            return

        if not self._has_sufficient_confidence_in_scope("", None):
            return

        if self.rewriter is None:
            return

        logger.info("Periodic check triggered reorganization")
        self.rewriter.run_tuning_loop(self._get_default_raw_path(), self._get_default_output_path())

    def _get_default_raw_path(self) -> str:
        return self.config.raw_path

    def _get_default_output_path(self) -> str:
        return self.config.output_base_path

    def get_status(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "trigger_mode": self.config.trigger_mode.value,
                "pending_events": len(self._ingestion_events),
                "last_periodic_run": self._last_periodic_run,
                "background_thread_alive": self._background_thread.is_alive() if self._background_thread else False,
                "config": {
                    "periodic_interval_seconds": self.config.periodic_interval_seconds,
                    "min_confidence": self.config.min_confidence,
                    "min_score": self.config.min_score,
                },
            }


def create_scheduler_from_env(
    rewriter,
    profiler,
    budget_manager,
    clock: Callable[[], float] = None,
) -> ReorganizationScheduler:
    import os

    trigger_mode_str = os.getenv("CHISEL_SCHEDULER_MODE", "periodic")
    trigger_mode = TriggerMode(trigger_mode_str)

    config = SchedulerConfig(
        trigger_mode=trigger_mode,
        periodic_interval_seconds=int(os.getenv("CHISEL_SCHEDULER_INTERVAL", "3600")),
        min_confidence=float(os.getenv("CHISEL_SCHEDULER_MIN_CONFIDENCE", "0.15")),
        min_score=float(os.getenv("CHISEL_SCHEDULER_MIN_SCORE", "1.0")),
        enable_background_thread=os.getenv("CHISEL_SCHEDULER_BACKGROUND", "true").lower() == "true",
        raw_path=os.getenv("CHISEL_RAW_PATH", SchedulerConfig.raw_path),
        output_base_path=os.getenv("CHISEL_OUTPUT_BASE_PATH", SchedulerConfig.output_base_path),
    )

    return ReorganizationScheduler(rewriter, profiler, budget_manager, config, clock)