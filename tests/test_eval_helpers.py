"""Tests for the evaluation helpers that do not need Spark or MinIO."""
import io
import math

import pytest

from eval.workload import build_airline_workload
from common.file_stats import overlapping
from eval.paper_report import agg, t95


def test_jittered_workload_is_reproducible_and_seed_dependent():
    a = build_airline_workload(20, seed=1)
    b = build_airline_workload(20, seed=1, jitter=True)
    c = build_airline_workload(20, seed=2, jitter=True)
    deterministic = build_airline_workload(20)
    assert [q.lo for q in build_airline_workload(20, seed=1, jitter=True)] == [q.lo for q in b]
    assert [q.lo for q in b] != [q.lo for q in c]
    # seed alone does not jitter; the default walk is unchanged
    assert [q.lo for q in a] == [q.lo for q in deterministic]
    assert [q.query_index for q in b] == list(range(60))
    assert all(-30 <= q.lo <= 120 for q in b if q.filter_column == "ArrDelay")


def test_agg_workload_never_aggregates_its_filter_column():
    wl = build_airline_workload(5, kind="agg")
    assert all(q.agg_columns and q.filter_column not in q.agg_columns for q in wl)
    assert wl[0].needed_columns == frozenset({"ArrDelay", "Distance", "TaxiOut", "AirTime"})
    assert build_airline_workload(5)[0].needed_columns == frozenset({"ArrDelay"})


def test_mixed_workload_interleaves_two_columns_per_phase():
    wl = build_airline_workload(10, kind="mixed")
    phase1 = [q.filter_column for q in wl if q.phase == "phase1"]
    assert phase1[:4] == ["ArrDelay", "DepDelay", "ArrDelay", "DepDelay"]
    assert {q.phase for q in wl} == {"phase1", "phase2", "phase3"}
    assert len(wl) == 30


def test_zone_map_overlap_keeps_unknown_and_boundary_files():
    files = [
        ("a", {"x": (0.0, 9.0)}),
        ("b", {"x": (10.0, 19.0)}),
        ("c", {"x": (20.0, 29.0)}),
        ("d", {"x": None}),          # no statistics: never skipped
        ("e", {"y": (0.0, 1.0)}),    # column absent: never skipped
    ]
    # predicate is lo <= x < hi
    assert overlapping(files, "x", 10, 20) == ["b", "d", "e"]
    assert overlapping(files, "x", 9, 10) == ["a", "d", "e"]
    assert overlapping(files, "x", 19, 21) == ["b", "c", "d", "e"]


def test_footer_parsing_matches_pyarrow_statistics(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    from common.file_stats import parse_footer_ranges

    table = pa.table({
        "v": [5.0, -3.0, None, 42.0] * 50,
        "allnull": pa.array([None] * 200, type=pa.float64()),
        "s": ["a", "b", "c", "d"] * 50,
    })
    path = tmp_path / "t.parquet"
    pq.write_table(table, path, row_group_size=50)
    data = path.read_bytes()
    meta_len = int.from_bytes(data[-8:-4], "little")
    ranges = parse_footer_ranges(data[-(meta_len + 8):])
    assert ranges["v"] == (-3.0, 42.0)
    assert "allnull" not in ranges or ranges["allnull"] is None
    assert ranges["s"] is None      # non-numeric: unknown, never skipped


def test_confidence_interval_math():
    m, ci, n = agg([10.0, 12.0, 14.0])
    assert (m, n) == (12.0, 3)
    assert ci == pytest.approx(t95(3) * 2.0 / math.sqrt(3))
    assert agg([5.0]) == (5.0, None, 1)
    assert agg([None, None]) == (None, None, 0)
