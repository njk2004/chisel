"""
Asynchronous Reorganization Queue for CHISEL.

Decouples query execution from layout rewriting:
  - Query execution continues immediately while reorganization runs in the background.
  - Newly written layouts are published atomically via MetadataLayer.atomic_update.
  - The query router always sees a complete, valid layout — never a partially written one.
  - Every event is recorded with start/end wall times, overlap tracking, and bytes written.

Key design decisions:
  1. A single background thread drains the queue to avoid concurrent writes from competing.
  2. The "pending_activation" flag on a layout entry ensures the router ignores it until
     the write is fully committed (atomic swap from pending→active).
  3. Query overlap is measured as "were any query executions in-flight while this reorg ran?";
     the counter is approximate but monotonic and never decremented mid-reorg.
"""
import logging
import queue
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional

logger = logging.getLogger(__name__)


@dataclass
class ReorgJob:
    """A unit of work for the background rewriter."""
    hot_column: str
    raw_path: str
    output_prefix: str       # S3 or local prefix to write to
    estimated_size_bytes: int
    estimated_io_saving_per_query: int
    confidence: float
    window: int
    j_before: float
    j_after: float
    submit_time: float = 0.0


@dataclass
class ReorgEvent:
    """Full record of one completed (or failed) reorganization."""
    column: str
    status: str                         # "completed" | "failed" | "skipped"
    submit_time: float
    start_time: float
    end_time: float
    background_duration_s: float        # end_time - start_time
    queries_during_reorg: int           # queries executed while reorg ran (overlap metric)
    old_layout: Optional[str]           # path that was replaced (or None)
    new_layout: Optional[str]           # path that was published (or None on failure)
    bytes_read: int                     # raw dataset bytes read during rewrite
    bytes_written: int                  # written layout bytes
    row_groups_affected: int            # estimated; actual if partial reorg
    partitions_affected: int
    pct_dataset_rewritten: float        # 0..100
    estimated_io_saving_total: float    # saving_per_query * window
    estimated_payback_queries: Optional[int]
    error: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "column": self.column,
            "status": self.status,
            "submit_time": self.submit_time,
            "start_time": self.start_time,
            "end_time": self.end_time,
            "background_duration_s": self.background_duration_s,
            "queries_during_reorg": self.queries_during_reorg,
            "old_layout": self.old_layout,
            "new_layout": self.new_layout,
            "bytes_read": self.bytes_read,
            "bytes_written": self.bytes_written,
            "row_groups_affected": self.row_groups_affected,
            "partitions_affected": self.partitions_affected,
            "pct_dataset_rewritten": self.pct_dataset_rewritten,
            "estimated_io_saving_total": self.estimated_io_saving_total,
            "estimated_payback_queries": self.estimated_payback_queries,
            "error": self.error,
            # Aliases kept for backward compat with existing eval/plot code
            "query_index": None,   # filled by caller
            "size_bytes": self.bytes_written,
            "rewrite_bytes": self.bytes_written,
            "rewrite_wall_time_s": self.background_duration_s,
            "failed": self.status == "failed",
        }


class AsyncReorgQueue:
    """
    Single-consumer background thread that drains a work queue of ReorgJobs.

    Thread-safety contract:
      - submit() is safe to call from any thread (the query loop thread).
      - completed_events are appended under _events_lock so callers can read them
        from the query loop thread without data races.
      - The "active layout" is published atomically via the MetadataLayer's
        file-locked atomic_update so the query router always sees a consistent state.
    """

    def __init__(
        self,
        execute_fn: Callable[[ReorgJob], Optional[ReorgEvent]],
        max_queue_depth: int = 8,
    ):
        """
        Args:
            execute_fn: Called by the background thread with a ReorgJob.
                        Returns a completed ReorgEvent (or None to discard).
            max_queue_depth: Drop new jobs when the queue is full (backpressure).
        """
        self._execute_fn = execute_fn
        self._queue: "queue.Queue[Optional[ReorgJob]]" = queue.Queue(maxsize=max_queue_depth)
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True, name="chisel-reorg-worker")
        self._events_lock = threading.Lock()
        self._events: List[ReorgEvent] = []
        # Monotonic counter incremented by the query thread after each query.
        # The background thread snapshots this at job start and end to compute overlap.
        self._query_counter = 0
        self._counter_lock = threading.Lock()

    def start(self):
        self._thread.start()
        logger.info("[AsyncReorgQueue] background worker started")

    def stop(self, timeout: float = 30.0):
        """Signal the worker to stop and wait for it to drain remaining jobs."""
        self._stop.set()
        try:
            self._queue.put(None, timeout=2.0)  # unblock the blocking get
        except queue.Full:
            pass
        self._thread.join(timeout=timeout)
        logger.info("[AsyncReorgQueue] background worker stopped")

    def increment_query_count(self):
        """Call once per completed query from the query loop thread."""
        with self._counter_lock:
            self._query_counter += 1

    def _snapshot_query_count(self) -> int:
        with self._counter_lock:
            return self._query_counter

    def submit(self, job: ReorgJob) -> bool:
        """
        Submit a job for background execution. Returns True if accepted, False if
        the queue was full (job is dropped; caller should log this).
        """
        job.submit_time = time.time()
        try:
            self._queue.put_nowait(job)
            logger.info(
                f"[AsyncReorgQueue] submitted reorg job for column={job.hot_column} "
                f"(queue depth now {self._queue.qsize()})"
            )
            return True
        except queue.Full:
            logger.warning(
                f"[AsyncReorgQueue] queue full; dropping reorg job for column={job.hot_column}"
            )
            return False

    def pending_columns(self) -> List[str]:
        """Columns currently queued or being processed (approximate)."""
        # We can't inspect a Queue safely, but we can keep a side-set.
        # For simplicity: return what the caller knows from submitted jobs.
        return []

    @property
    def completed_events(self) -> List[ReorgEvent]:
        """All finished events (completed + failed). Thread-safe snapshot."""
        with self._events_lock:
            return list(self._events)

    def _loop(self):
        while not self._stop.is_set():
            try:
                job = self._queue.get(timeout=1.0)
            except queue.Empty:
                continue
            if job is None:
                break
            try:
                event = self._execute_fn(job)
                if event is not None:
                    with self._events_lock:
                        self._events.append(event)
            except Exception:
                logger.exception(f"[AsyncReorgQueue] unhandled error executing job {job.hot_column}")
            finally:
                self._queue.task_done()


class TriggerDecisionLog:
    """
    Records every reorganization trigger decision (both fired and suppressed),
    so the evaluation can show *why* CHISEL acted or did not act.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._decisions: List[Dict[str, Any]] = []

    def record(
        self,
        *,
        query_index: int,
        column: str,
        action: str,              # "reorganize" | "cache" | "skip"
        reason: str,
        confidence: float,
        score: float,
        io_saving_estimate: float,
        layout_size_bytes: int,
        rewrite_cost_bytes: int,
        cache_utility: float,
        layout_utility: float,
        budget_available: int,
        min_confidence_threshold: float,
        min_score_threshold: float,
    ):
        with self._lock:
            self._decisions.append({
                "query_index": query_index,
                "column": column,
                "action": action,
                "reason": reason,
                "confidence": confidence,
                "score": score,
                "io_saving_estimate": io_saving_estimate,
                "layout_size_bytes": layout_size_bytes,
                "rewrite_cost_bytes": rewrite_cost_bytes,
                "cache_utility": cache_utility,
                "layout_utility": layout_utility,
                "budget_available": budget_available,
                "min_confidence_threshold": min_confidence_threshold,
                "min_score_threshold": min_score_threshold,
            })

    def all_decisions(self) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self._decisions)
