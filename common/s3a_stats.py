"""
Storage-side I/O measurement from the Hadoop S3A connector itself.

Spark's `inputBytes` stage metric counts bytes a scan *produced*, including
scans of in-memory cached relations. That is why a CHISEL/Pixels-Style query
served from the column cache used to show ~980 MB of "scan bytes" even
though it never touched MinIO, and why the paper needed a hand-derived
"storage-side estimate".

In Spark local mode the executors run inside the driver JVM, so the S3A
filesystem's own counters (the same ones `hadoop fs` and S3A's IOStatistics
report) are readable from the driver via Py4J. Taking a before/after delta
around each query gives, per query:

  storage_bytes_read    bytes actually streamed from the object store
  storage_get_requests  HTTP GET requests issued to the object store
  storage_open_ops      input streams opened (one per file split/range)

These are measured, not estimated. They are only per-query exact when
nothing else reads from S3A concurrently, i.e. with synchronous
reorganization (CHISEL_ASYNC_REORG=false, the default for the paper runs).
With async reorganization the background rewrite's reads land in whichever
query's window they overlap; records carry `concurrent_reorg=True` then.
"""
import logging
from dataclasses import dataclass, field
from typing import Dict, Optional

logger = logging.getLogger(__name__)

# Statistic names from org.apache.hadoop.fs.s3a.Statistic (Hadoop 3.3.x).
# Missing names simply read as None and are ignored.
_BYTES_KEYS = ("stream_read_bytes",)
_GET_KEYS = ("action_http_get_request",)
_OPEN_KEYS = ("stream_read_opened", "op_open")


@dataclass
class S3ASnapshot:
    legacy_bytes_read: int = 0
    legacy_read_ops: int = 0
    longs: Dict[str, int] = field(default_factory=dict)


@dataclass
class S3ADelta:
    bytes_read: Optional[int]
    get_requests: Optional[int]
    open_ops: Optional[int]


class S3AStats:
    """Cheap before/after snapshots of the JVM-wide S3A counters."""

    def __init__(self, spark):
        self._fs_cls = None
        self.available = True
        try:
            self._fs_cls = spark._jvm.org.apache.hadoop.fs.FileSystem
            self.snapshot()
        except Exception as e:  # Py4J errors are not OSError
            logger.warning(f"S3A statistics unavailable, storage-side metrics disabled: {e}")
            self._fs_cls = None
            self.available = False

    def _wanted_keys(self):
        return _BYTES_KEYS + _GET_KEYS + _OPEN_KEYS

    def snapshot(self) -> S3ASnapshot:
        snap = S3ASnapshot()
        if self._fs_cls is None:
            return snap
        # Legacy per-scheme statistics: S3AInputStream increments bytesRead.
        for st in self._fs_cls.getAllStatistics():
            if str(st.getScheme()).lower() == "s3a":
                snap.legacy_bytes_read += int(st.getBytesRead())
                snap.legacy_read_ops += int(st.getReadOps())
        # StorageStatistics registered by S3A (IOStatistics-backed in 3.3.x).
        it = self._fs_cls.getGlobalStorageStatistics().iterator()
        while it.hasNext():
            ss = it.next()
            name = str(ss.getName()).lower()
            if "s3a" not in name:
                continue
            for key in self._wanted_keys():
                try:
                    v = ss.getLong(key)
                except Exception:
                    v = None
                if v is not None:
                    snap.longs[key] = snap.longs.get(key, 0) + int(v)
        return snap

    @staticmethod
    def _delta_of(keys, before: S3ASnapshot, after: S3ASnapshot) -> Optional[int]:
        for k in keys:
            if k in after.longs:
                return max(0, after.longs[k] - before.longs.get(k, 0))
        return None

    def delta(self, before: S3ASnapshot, after: S3ASnapshot) -> S3ADelta:
        if not self.available:
            return S3ADelta(None, None, None)
        bytes_read = self._delta_of(_BYTES_KEYS, before, after)
        if bytes_read is None or bytes_read == 0:
            legacy = max(0, after.legacy_bytes_read - before.legacy_bytes_read)
            bytes_read = legacy if (bytes_read is None or legacy > 0) else bytes_read
        open_ops = self._delta_of(_OPEN_KEYS, before, after)
        if open_ops is None:
            open_ops = max(0, after.legacy_read_ops - before.legacy_read_ops)
        return S3ADelta(
            bytes_read=bytes_read,
            get_requests=self._delta_of(_GET_KEYS, before, after),
            open_ops=open_ops,
        )
