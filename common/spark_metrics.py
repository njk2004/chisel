"""
Real, per-query I/O measurement — batched.

The first version of this called Spark's Status REST API and slept ~0.3s
AFTER EVERY QUERY to let the listener bus catch up. At 500 queries/phase x
4 baselines = 2000 queries, that's ~600s of pure sleep before any real
Spark work even starts, plus 2000 growing JSON payloads to parse. That's
the dominant cost at this scale — not the actual scan I/O.

Fix: run an entire baseline's queries with only local wall-clock timing
(cheap, no REST calls), then do ONE reconciliation pass at the end:
  1. fetch /jobs?status=succeeded once -> every job since this baseline
     started, each with its stageIds, in submission order (one Spark job
     per .count() action, so "the Nth new job" = "the Nth query", in order)
  2. fetch /stages?status=complete once -> inputBytes/numTasks per stage
  3. sum each job's stages' inputBytes/numTasks, zip back onto the
     per-query records in order

This is ~8 REST calls total for a full 4-baseline run instead of ~4000,
with no accuracy loss — it's the same ground-truth Spark metrics, just
collected once instead of once-per-query.
"""
import logging
import time
import urllib.request
import json
from contextlib import contextmanager
from dataclasses import dataclass
from urllib.parse import urlparse

logger = logging.getLogger(__name__)


@dataclass
class QueryIOResult:
    bytes_read: int
    num_tasks: int
    stage_count: int


def _resolve_ui_base_url(spark, fallback: str = "http://localhost:4040") -> str:
    """Spark moves its UI to 4041, 4042, ... when 4040 is taken (e.g. the
    scalability sweep, or a leftover session). Ask the context where the UI
    really is instead of assuming 4040."""
    try:
        port = urlparse(spark.sparkContext.uiWebUrl or "").port
        if port:
            return f"http://localhost:{port}"
    except Exception:
        pass
    return fallback


class SparkQueryMetrics:
    # Each measured query runs in its own Spark job group "<prefix><n>".
    GROUP_PREFIX = "chisel_query:"

    def __init__(self, spark, ui_base_url: str = None):
        self.spark = spark
        self.app_id = spark.sparkContext.applicationId
        self.base_url = ui_base_url or _resolve_ui_base_url(spark)
        self._batch_start_job_id = -1
        self._query_idx = 0

    @contextmanager
    def query_scope(self):
        """Wrap each measured query's action in this.

        Metrics used to be matched to queries by position ("the Nth new job
        is the Nth query"). That breaks as soon as a runner launches any
        other Spark job mid-batch (cache materialization .count(), the
        reorganization write): every later query then got the wrong query's
        bytes_read/num_tasks, or the tail was truncated. It also breaks if a
        query ever spans more than one job (e.g. with AQE on, each
        shuffle-then-count becomes two jobs).

        Giving every query its own job group lets finish_batch attribute
        stages to exactly the query that ran them, and ignore everything else.
        """
        sc = self.spark.sparkContext
        sc.setJobGroup(f"{self.GROUP_PREFIX}{self._query_idx}", "chisel measured query")
        self._query_idx += 1
        try:
            yield
        finally:
            sc.setLocalProperty("spark.jobGroup.id", None)
            sc.setLocalProperty("spark.job.description", None)

    def _fetch_json(self, path: str):
        url = f"{self.base_url}/api/v1/applications/{self.app_id}{path}"
        with urllib.request.urlopen(url, timeout=15) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def start_batch(self):
        """Call once before a baseline's whole query loop (not per query)."""
        try:
            jobs = self._fetch_json("/jobs?status=succeeded")
            self._batch_start_job_id = max((j["jobId"] for j in jobs), default=-1)
        except Exception:
            self._batch_start_job_id = -1
        self._query_idx = 0

    def finish_batch(self, expected_count: int, settle_seconds: float = 1.0):
        """Call once after a baseline's whole query loop. Returns a list of
        QueryIOResult, one per query, in the same order the queries ran."""
        time.sleep(settle_seconds)  # one settle wait for the whole batch, not 2000 of them

        try:
            jobs = self._fetch_json("/jobs?status=succeeded")
            stages = self._fetch_json("/stages?status=complete")
        except Exception as e:
            logger.warning(f"Could not reach Spark Status API for batch reconciliation: {e}")
            return [QueryIOResult(0, 0, 0) for _ in range(expected_count)]

        stage_map = {s["stageId"]: s for s in stages}

        # query index -> set of stage ids (a set: with AQE the same shuffle
        # stage can be listed by two jobs of one query and must count once)
        stages_by_query = {}
        for j in jobs:
            group = j.get("jobGroup") or ""
            if j["jobId"] <= self._batch_start_job_id or not group.startswith(self.GROUP_PREFIX):
                continue
            try:
                idx = int(group[len(self.GROUP_PREFIX):])
            except ValueError:
                continue
            stages_by_query.setdefault(idx, set()).update(j.get("stageIds", []))

        results = []
        for idx in range(expected_count):
            stage_ids = stages_by_query.get(idx, set())
            results.append(QueryIOResult(
                bytes_read=sum(stage_map.get(sid, {}).get("inputBytes", 0) for sid in stage_ids),
                num_tasks=sum(stage_map.get(sid, {}).get("numTasks", 0) for sid in stage_ids),
                stage_count=len(stage_ids),
            ))

        missing = [i for i in range(expected_count) if i not in stages_by_query]
        unexpected = [i for i in stages_by_query if i >= expected_count]
        if missing or unexpected:
            logger.warning(
                f"Expected {expected_count} measured queries; no Spark job found for {len(missing)} "
                f"of them and {len(unexpected)} extra were found (job_id > {self._batch_start_job_id}). "
                f"Missing queries get bytes_read/num_tasks = 0. This can happen if a query ran outside "
                f"query_scope() or the UI lagged; if it happens often, raise --settle-seconds or check "
                f"the Spark UI manually at the port this container exposes."
            )

        return results
