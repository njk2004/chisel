# CHISEL: changes for the conference version

This note covers what changed in the code, why a reviewer would care, how
to rerun everything, and what to change in the paper once the new numbers
are in. The architecture is unchanged: profiler → objective → budget
manager → cache/rewriter → metadata layer → router.

None of the new numbers exist yet. The code was compile-checked, unit-tested
(new `tests/test_eval_helpers.py`), and driven end to end through every
runner, ablation, sweep and workload against stubbed Spark/MinIO (both sync
and async reorganization). It has **not** run against real Spark here: there
is no Java on this machine. Do the smoke test (§3.1) first.

---

## 1. What a reviewer would flag in the current draft

In order of severity:

| # | Issue in the draft | Fix in this version |
|---|---|---|
| 1 | Ablation section is empty (Table VIII is all TBD) | 9 runnable ablations, one switch each (§2.6); `--skip-core` runs them without rerunning the baselines |
| 2 | Single run, no variance | `--seed` (seeded workload jitter), `REPEATS=3`; `paper_report.py` reports mean ± 95% CI |
| 3 | Headline scan bytes include in-memory cache scans; the paper needs a hand-derived "storage-side estimate" | Real per-query **storage bytes and GET requests from the S3A connector** (§2.1) |
| 4 | Static-Sort is built with a weaker layout than CHISEL (round-robin `repartition(32)` vs `repartitionByRange`) | Every sorted copy uses the same writer (§2.2) |
| 5 | CHISEL doesn't reduce read tasks (374 vs 373/query); steady-state latency of ~1.5 s for 6.7 MB read | File-level zone maps (per-file min/max) in the metadata layer, applied to every method (§2.3) |
| 6 | Cache benefit is in profiler-score units, layout benefit in bytes (stated as a limitation) | Both in bytes (§2.4) |
| 7 | Eq. (4) uses popularity as selectivity (σ = p·r = p²), so a column filtered by half the queries is never worth sorting (20·p³ > 4.3 needs p > 0.6) | Optional measured cost model with self-calibrating ρ (§2.5); the old model stays the default and is described as is |
| 8 | The 3 rewrites (5,812 s) never pay back in wall-clock | Writer fix (§2.2) and file skipping (§2.3) attack both sides; `table_cost` reports net wall-clock per method |
| 9 | Only the "one hot column per phase, COUNT(*)" workload, which favours a whole-column cache | `agg` (filter + payload aggregates) and `mixed` (two hot columns per phase) workloads (§2.7) |
| 10 | No upper bound to compare against | `static_oracle`: one sorted copy per workload column, built up front (§2.8) |
| 11 | Table II ‡: Ingest-Order reports 9.08 GB of storage | Fixed: it listed the shared `work/` prefix |

## 2. Code changes

### 2.1 Storage-side I/O measured from S3A (`common/s3a_stats.py`)
In Spark local mode, executors run in the driver JVM. So the S3A filesystem's
own counters can be read through Py4J before and after each query. New
per-query fields:

- `storage_bytes_read`: bytes streamed from MinIO
- `storage_get_requests`: HTTP GETs (a far better request-count metric than read tasks, and the one Pixels reports)
- `storage_open_ops`
- `files_scanned`
- `served_from` (`raw` / `compacted` / `layout` / `cache`)
- `planning_ms`

The summary adds `storage_bytes_total/mean/p50/p95`, `storage_get_requests_mean`,
`files_scanned_mean`, a `served_from_breakdown`, the bytes read by setup,
rewrites and cache fills, and `adaptation_lag` on storage bytes.
`adaptation_lag_spark_bytes` keeps the old definition.

These per-query values are exact only when nothing else reads S3A at the
same time. That is why `.env` now sets `CHISEL_ASYNC_REORG=false`. If you
run async, affected queries are flagged `concurrent_reorg=True`.

### 2.2 One fair writer for every sorted copy (`eval/baselines_real.py::write_sorted_layout`)
Static-Sort, Static-Sort-Alt, Static-Oracle and CHISEL all use range
partitioning on the sort column, with a monotonically increasing tie-breaker
so heavy keys and NULLs spread across tasks instead of piling into one
straggler. All use the same partition count (`CHISEL_NUM_OUTPUT_PARTITIONS=32`).
Static-Sort previously used round-robin partitioning, so every file spanned
the whole key range. The tie-breaker should also cut CHISEL's rewrite time,
which was 1,562–2,129 s against 596 s for Static-Sort on the same data.

### 2.3 File-level skipping (`common/file_stats.py`)
Each Parquet footer is fetched once (two ranged GETs per file, no Spark job).
The router then hands Spark only the files whose [min, max] overlaps the
predicate, the way Delta and Iceberg manifests do. This applies to **every**
method (`CHISEL_FILE_SKIPPING=true`). Ingest-order files each span the whole
domain (checked on your `part_0000.parquet`: ArrDelay −1410…1435), so the
baselines gain nothing unfairly. Index build time is part of CHISEL's rewrite
time. DataFrame-creation time is reported separately as `planning_ms`.

### 2.4 Budget fixes (`eval/baselines_real.py`, `src/budget_manager.py`)
- A cache entry's benefit is now W·Î_cur bytes, the same unit as a layout's benefit W·(Î_cur − Î_new).
- A reorganization reserves the expected layout size: raw size × the written/raw ratio seen so far (1.1 before the first layout).
- The column's own cache is excluded from eviction, so its bytes are no longer counted twice.
- After publishing, any overshoot is evicted from other artifacts.
- `BudgetManager.request_allocation(..., exclude_keys=...)` was added to support this.
- Cache accounting counts spilled bytes too: `memSize + diskSize`, because `cache()` is MEMORY_AND_DISK.
- A rejected cache fill is no longer re-materialized after every query: it is retried every 25 queries, or never if it can't fit at all.

### 2.5 Optional measured cost model (`CHISEL_COST_MODEL=measured`)
- Î_cur is a moving average of the storage bytes the column's raw-served queries actually read.
- ρ is re-estimated from the layouts already built (`CHISEL_CALIBRATE_PRUNING`).
- Unlike Eq. (7), D no longer cancels: a rewrite needs about 3D / (Î_cur(1−ρ)) future queries to pay back. That is roughly 55–75 queries on the airline data, so W₀ must be about 100–150. `run_all_experiments.sh` sweeps W₀ = 50…250 under this model.

### 2.6 Ablations (each changes exactly one thing)
`chisel_no_cache`, `chisel_no_sort`, `chisel_profiler_only`,
`chisel_no_budget`, `chisel_no_adaptation`, **`chisel_no_decay`** (λ = 1,
tests contribution 1), **`chisel_no_amortization`** (W = 1, tests
contribution 2), **`chisel_no_file_skipping`**, and optionally
`chisel_no_smart_trigger`.

- `chisel_no_incremental` was dropped from the set: it was identical to full CHISEL.
- The missing `chisel_no_adaptation` is now included.
- Ablations and sweeps are parameter overrides (`ChiselRunner(overrides=...)`), not module reloads.

### 2.7 Workloads (`eval/workload.py`, `--workload`, `--seed`)
- `shift`: unchanged default.
- `agg`: `COUNT, SUM, AVG, MAX` over three payload columns. A whole-column cache must now hold four columns (~4 GB), which exceeds Pixels-Style's 1 GiB cache. A sorted layout prunes all four. This is the workload on which the proposal's C5 claim can be tested.
- `mixed`: two interleaved hot columns per phase. Use it with the measured cost model (see §1 #7).

### 2.8 Other
- `static_oracle` baseline (`--include-oracle`).
- Warm-up: 2 unmeasured queries per method (`--warmup-queries`).
- `--reuse-static-layouts` reuses copies built by the same writer, through a marker file.
- `--baselines`, `--skip-core`, `--results-name`, and a generic `--sweep field=v1,v2`.
- `cleanup.py --clean chisel` deletes only CHISEL's own copies.
- Bug fixes:
  - Async reorg used to drop the column's cache at submit, so every query during a multi-minute rewrite fell back to a full raw scan. The cache now bridges the rewrite.
  - Reorg events were duplicated or lost at teardown.
  - Sweep warnings were attached to the wrong result.
  - A metadata read error wiped the layout registry.
  - Pixels-Style now really evicts in LRU order, as the paper says.

## 3. How to run

The code is volume-mounted into the containers, so no rebuild is needed.

### 3.1 Smoke test first (≈15–20 min)
```bash
docker compose run --rm eval-runner python eval/run_eval_real.py --dataset airline --raw-prefix raw/airline_n10 --queries-per-phase 10 --baselines ingest_order,static_zorder,chisel --output-dir eval/results/smoke
```
Check in the log and in `eval/results/smoke/eval_results_real.json`:
- No `S3A statistics unavailable` warning, and `storage_bytes_read` is non-null and non-zero for raw queries. If `storage_get_requests` is null, your Hadoop build names that counter differently; bytes still work.
- `files_scanned` is small (1–3) on Static-Sort's ArrDelay queries.
- `[zone-map] indexed N files` lines appear.

### 3.2 Everything
```bash
docker compose run --rm eval-runner bash run_all_experiments.sh
```
Stages (each is resumable, so you can rerun with `STAGES="..."`):

| Stage | What | Rough time* |
|---|---|---|
| `core` | 6 baselines + oracle, 375 queries, `REPEATS=3` seeds | 2–3 h first repeat (builds static copies), then ~1.5–2 h each |
| `ablation` | full CHISEL + 8 ablations, `ABL_REPEATS=1` | 5–8 h |
| `sweep` | W₀, λ, check interval m, budget B; measured-model W₀ sweep | 10–14 h |
| `workloads` | `agg` and `mixed` (all baselines) | 2 × 2–3 h |
| `report` | `eval/results/paper/report/*.csv/.tex`, `fig_ablation.png` | seconds |

\*Extrapolated from your previous logs (static build ≈ 600 s; ~1.5 s/query
before file skipping). Your first runs will give the real figures.

Stages run in the order core → ablation → workloads → sweep → report, so the
essential results finish first. Each CHISEL run deletes its own layout copies
after its metrics are saved (`CHISEL_KEEP_LAYOUTS=true` keeps them). Peak
MinIO data is therefore about 27–30 GB: raw 2.9 + static copies ~15 + one CHISEL
run ≤ 9.2. Spark's temporary shuffle/spill during a rewrite adds ~3–6 GB.

Why an earlier run reached ~200 GB: every rewrite leaves ~4 GB of Spark shuffle
files, which Spark deletes only when their JVM objects are garbage-collected
or the process exits, and the old script ran 40+ rewrites in one process.
Now (1) every ablation and sweep point runs in its own process, (2) after each
runner the harness forces GC so Spark's cleaner deletes them
(`release_spark_temp`), with `spark.cleaner.periodicGC.interval=5min` as a
backstop, and (3) a `=== DISK after <runner>: Spark temp X GB, MinIO bucket Y GB ===`
line is logged after every runner so you can watch it.

## 4. What to change in the paper

- **Abstract / conclusion.** Quote storage-side bytes (measured), GET requests,
  steady-state ratio and latency with CIs. Drop "storage-side estimate".
- **III-B.** If decay matters (see `chisel_no_decay`), say so with the lag
  numbers.
- **III-C.** Keep Eq. (4)–(7), but call σ = p·r a popularity proxy, not a
  selectivity estimate. Add the measured model as a variant and report the
  W₀ sweep under it. The sentence "D cancels out" becomes a stated
  limitation of the proxy.
- **III-D.** Delete the "different units" limitation. Both benefits are in
  bytes now.
- **III-E.** Describe the shared range-partitioned writer and the per-file
  zone maps in the metadata layer. One paragraph is enough.
- **IV-A.** Use the S3A-measured bytes and GET requests (replacing the
  read-task proxy as the request metric), 2 warm-up queries per method,
  3 seeds with mean ± 95% CI, and `CHISEL_ASYNC_REORG=false`. Add
  Static-Oracle to Methods. Say explicitly that Static-Sort and CHISEL
  share the writer.
- **IV-B.** `table_main` replaces Table I. `table_steady` gives the
  steady-state paragraph directly. `table_cost` adds "I/O saved per extra
  GB" (the proposal's C5 claim) and net wall-clock break-even.
- **IV-E.** Report Pixels-Style vs CHISEL on both `shift` and `agg`.
  Whatever comes out, the paragraph "a workload whose hot set does not fit
  the cache … we did not run" can now be backed by data.
- **V.** `table_ablation` + `fig_ablation` replace Table VIII and Fig. 6.
  Add a short "Sensitivity" subsection from `table_sweep`.
- **Limitations.** Remove the items fixed above. Keep: one dataset at
  2.9 GB (the proposal promised about 100 GB), single node, whole-column
  cache granularity, full-table (non-incremental) rewrites. The proposal's
  C3 "incremental, ingest-synchronized" reorganization is **not**
  implemented or evaluated, so don't claim it.
- **References.** Pixels is Bian & Ailamaki, *ICDE* 2022 (your PDF). The
  remaining TODO references still need filling.

## 5. Files touched

New: `common/s3a_stats.py`, `common/file_stats.py`, `eval/paper_report.py`,
`tests/test_eval_helpers.py`, `IMPROVEMENTS.md`.

Modified:
- `eval/baselines_real.py` (rewritten)
- `eval/run_eval_real.py`
- `eval/workload.py`
- `src/config.py`
- `src/budget_manager.py` (`exclude_keys`)
- `src/metadata_layer.py` (keeps the registry on a read error)
- `common/spark_cache_utils.py`
- `common/s3_utils.py` (JSON markers)
- `eval/plot_results.py`, `eval/generate_tables.py` (ablation names)
- `eval/run_scalability.py` (`--extra-args`)
- `eval/cleanup.py` (`--clean chisel`)
- `run_all_experiments.sh`
- `.env`, `.env.example` (new keys appended)
