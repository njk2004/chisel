"""
File-level zone maps (per-file min/max per column) read from Parquet footers.

Spark reading a plain Parquet directory launches a task per file split and
only prunes *inside* each task, via row-group statistics. On a sorted layout
a 10-minute ArrDelay window touches 1-2 of ~24 files, yet Spark still
schedules ~385 tasks that each open a file and read its footer. That fixed
per-task cost, not bytes, dominated CHISEL's steady-state latency
(~1.5 s for 6.7 MB read).

Lakehouse table formats avoid this with file-level statistics in their
manifests (Delta's per-file min/max, Iceberg's manifest column bounds). This
module gives every runner the same capability: the footer of each Parquet
object is fetched once with two ranged GETs (no Spark job, no full read), and
`files_for()` returns only the files whose [min, max] overlaps the query's
range predicate. It is applied identically to every baseline, so ingest-order
files (whose ranges all span the full domain) get no benefit, and the
comparison stays fair.
"""
import logging
import struct
import time
from typing import Dict, List, Optional, Tuple

logger = logging.getLogger(__name__)

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except Exception:  # pragma: no cover - pyarrow is in requirements.txt
    pa = None
    pq = None

# (min, max) per column; None means "unknown, never skip this file".
ColumnRange = Optional[Tuple[float, float]]


def split_s3a_path(path: str) -> Tuple[str, str]:
    rest = path[len("s3a://"):] if path.startswith("s3a://") else path
    bucket, _, prefix = rest.partition("/")
    return bucket, prefix.rstrip("/")


def parse_footer_ranges(tail: bytes) -> Dict[str, ColumnRange]:
    """Per-column numeric (min, max) for one Parquet file, from the bytes of
    its footer (metadata + 4-byte length + 'PAR1'). Row groups that are
    entirely null are ignored; a row group without usable statistics makes
    that column unknown for the whole file."""
    md = pq.read_metadata(pa.BufferReader(b"PAR1" + tail))
    ranges: Dict[str, ColumnRange] = {}
    unknown = set()
    for i in range(md.num_row_groups):
        rg = md.row_group(i)
        for j in range(rg.num_columns):
            col = rg.column(j)
            name = col.path_in_schema
            if name in unknown:
                continue
            st = col.statistics
            if st is not None and st.null_count is not None and st.null_count >= rg.num_rows:
                continue  # all-null row group: matches no range predicate
            if st is None or not st.has_min_max or not isinstance(st.min, (int, float)) \
                    or not isinstance(st.max, (int, float)):
                unknown.add(name)
                ranges[name] = None
                continue
            lo, hi = float(st.min), float(st.max)
            prev = ranges.get(name)
            ranges[name] = (lo, hi) if prev is None else (min(prev[0], lo), max(prev[1], hi))
    for name in unknown:
        ranges[name] = None
    return ranges


def overlapping(ranges: List[Tuple[str, Dict[str, ColumnRange]]], column: str,
                lo: float, hi: float) -> List[str]:
    """Files whose [min, max] may contain a row with lo <= column < hi.
    Files with no statistics for the column are always kept."""
    keep = []
    for path, cols in ranges:
        if column not in cols:
            keep.append(path)
            continue
        r = cols[column]
        if r is None or (r[1] >= lo and r[0] < hi):
            keep.append(path)
    return keep


class FileZoneMapIndex:
    """Lazily built, cached zone maps for every dataset path a runner reads."""

    def __init__(self):
        self._index: Dict[str, List[Tuple[str, Dict[str, ColumnRange]]]] = {}
        self.build_seconds_total = 0.0
        self.footer_get_requests = 0
        self.available = pq is not None

    def _read_tail(self, client, bucket: str, key: str) -> bytes:
        last8 = client.get_object(Bucket=bucket, Key=key, Range="bytes=-8")["Body"].read()
        if len(last8) != 8 or last8[4:] != b"PAR1":
            raise ValueError(f"{key} is not a Parquet file")
        (meta_len,) = struct.unpack("<I", last8[:4])
        tail = client.get_object(Bucket=bucket, Key=key, Range=f"bytes=-{meta_len + 8}")["Body"].read()
        self.footer_get_requests += 2
        return tail

    def build(self, path: str):
        if path in self._index:
            return self._index[path]
        if not self.available:
            return None
        t0 = time.perf_counter()
        from common.s3_utils import get_s3_client
        bucket, prefix = split_s3a_path(path)
        client = get_s3_client()
        entries = []
        paginator = client.get_paginator("list_objects_v2")
        try:
            for page in paginator.paginate(Bucket=bucket, Prefix=prefix + "/"):
                for obj in page.get("Contents", []):
                    key = obj["Key"]
                    name = key.rsplit("/", 1)[-1]
                    if not name.endswith(".parquet") or name.startswith(("_", ".")) or obj["Size"] < 12:
                        continue
                    ranges = parse_footer_ranges(self._read_tail(client, bucket, key))
                    entries.append((f"s3a://{bucket}/{key}", ranges))
        except Exception as e:
            logger.warning(f"[zone-map] could not index {path}, file skipping off for it: {e}")
            self._index[path] = None
            return None
        self.build_seconds_total += time.perf_counter() - t0
        self._index[path] = entries
        logger.info(f"[zone-map] indexed {len(entries)} files under {path} "
                    f"in {time.perf_counter() - t0:.2f}s")
        return entries

    def files_for(self, path: str, column: str, lo: float, hi: float) -> Optional[List[str]]:
        """Matching files, or None to read the whole path (no index, or no
        file could be skipped, in which case the plain directory read is
        identical and avoids re-listing)."""
        entries = self.build(path)
        if not entries:
            return None
        keep = overlapping(entries, column, lo, hi)
        if len(keep) == len(entries):
            return None
        if not keep:
            # Nothing can match. Still run the query (on one file) so every
            # query produces exactly one measured Spark job.
            keep = [entries[0][0]]
        return keep

    def forget(self, path: str):
        self._index.pop(path, None)
