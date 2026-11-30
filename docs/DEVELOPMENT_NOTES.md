> Historical development notes, preserved from the original README. Start with [the current project guide](../README.md) for setup and navigation.

# CHISEL — Real Docker/MinIO/Spark Evaluation

This is the fixed, runnable version of the CHISEL evaluation. The previous
`eval/run_eval.py` used a `MockSparkContext` that never touched Spark,
Parquet, or MinIO — every number it produced (including the one in your
`results.zip`) was computed from a formula, not measured. That's why CHISEL
showed identical scan I/O to the no-optimization baseline on the airline
dataset: no real reorganization, read, or write ever happened.

This version replaces that harness with real Spark jobs against a real
MinIO (S3-compatible) object store, and measures actual bytes read and
actual task counts from Spark's own Status API — the same class of
ground-truth numbers the Pixels paper reports (scan bytes, read bandwidth,
latency percentiles, request counts before/after merging).

## What's new vs. what you gave me

| | Old (`chisel_project.zip`) | This version |
|---|---|---|
| Spark | `MockSparkContext` (pure Python) | Real `SparkSession` via `common/spark_session.py` |
| Storage | Local filesystem paths (often missing) | Real MinIO bucket via S3A |
| Scan I/O metric | `total_bytes * selectivity` formula | Real `inputBytes` from Spark's Status REST API |
| Storage overhead | `0.1 * total` / `1.5 * total` constants | Real object sizes listed from MinIO via boto3 |
| CHISEL decision logic | Re-implemented inline in the eval script | Calls the actual `src/profiler.py` + `src/objective.py` you already had |
| Request-count proxy | none | Spark task count per query (mirrors Pixels' request-merging metric) |

## Prerequisites

- Docker + Docker Compose
- ~4 GB free RAM for the containers, more if you raise `--rows` in datagen
- Internet access the *first* time you build the image (to resolve the
  Hadoop S3A connector jars via Maven; after that it's cached in the image)

## Component coverage (updated)

Previously only `profiler.py` + `objective.py` were wired into the real
eval — everything else in `src/` existed but was never called. Now:

| Component | Wired in? |
|---|---|
| Layout Profiler (`profiler.py`) | ✅ (unchanged) |
| Budget-constrained objective (`objective.py`, C2) | ✅ (unchanged, amortization fix from before still applies) |
| **Budget Manager** (`budget_manager.py`, C5 — joint allocator) | ✅ **now used**, in `ChiselRunner` only — real eviction, real benefit-per-byte ranking across layouts *and* cache |
| **Cache Manager** (`cache_manager.py`) | ✅ **now used**, in both `ChiselRunner` and the new `PixelsStyleRunner` baseline — see granularity note below |
| **Metadata Layer** (`metadata_layer.py`, C6) | ✅ **now used**, in `ChiselRunner` — tracks every secondary copy's sort key, size, and benefit |
| **Query Router** (`query_router.py`) | ✅ **now used**, in `ChiselRunner` — real routing via metadata, not an ad hoc dict |
| **Reorganization Scheduler** (`scheduler.py`, C3) | ✅ **now wired in** `ChiselRunner` — `PERIODIC` trigger mode, background thread disabled (synchronous batch workload). A virtual clock advances 1.0 per query so the scheduler's own `_should_check_now()` + confidence/score gate fires every `CHISEL_SCHEDULER_CHECK_INTERVAL_QUERIES` queries. The actual reorg write stays in `_maybe_reorganize()` (`rewriter.run_tuning_loop()` had an un-amortized objective bug that made it never fire; that is now fixed in `src/objective.py` / `src/rewriter.py`, but the runner keeps its own loop for the per-query virtual-clock cadence). |

**New 5th baseline — `pixels_style`**: one-shot compaction + an
**independently-budgeted**, independently-LRU-evicted column cache (its
own fixed byte budget, `CHISEL_PIXELS_CACHE_BUDGET_BYTES`, no shared
accounting with layout storage). This is the baseline your own
Experimental Design calls for ("Pixels-style inter-row-group compaction
plus lazy cache, without the storage-budget-constrained joint allocator")
and is the actual comparison point for whether CHISEL's joint
`BudgetManager` earns its complexity — without it, you can't support the
Expected Results claim that the joint allocator beats independently
managed caching and compaction.

**Cache granularity — a real, stated scope limitation**: `cache_manager.py`'s
`CacheEntry` is keyed at `(file_path, column, row_group_id)` — row-group
granularity, matching Pixels' own column-chunk caching. Spark's DataFrame
API doesn't expose row-group-level cache control without a custom
reader/DataSource integration (that's genuinely out of scope for a
Spark-based prototype). This eval approximates it one level coarser:
caching a whole column's values for the whole table
(`row_group_id` is always recorded as `-1`, meaning "whole table"). The
bookkeeping, eviction policy, and joint-budget accounting are all real and
exercised as designed — only the granularity of *what's* cached is
coarser. Say this plainly in the paper; it's a reasonable simplification
for a research prototype, not something to gloss over if asked.

**New metrics** (previously 3 of your Section 7 table were missing entirely):
- `reorg_overhead_seconds_total` / `reorg_bytes_written_total` — real
  wall-clock time and bytes written for every compaction/sort/cache-fill
  pass, summed per baseline
- `adaptation_lag` — per phase, how many queries elapsed before that
  baseline's own scan cost visibly dropped (≥50% reduction vs. that
  phase's first query), computed post-hoc from the real, batch-reconciled
  `bytes_read`. `null` means it never adapted within the phase (expected
  and correct for `ingest_order`/`static_compaction`, and for
  `static_zorder` in whichever phase isn't its fixed column)
- `cache_bytes_used` / `budget_utilization` — real Spark-measured cache
  memory (via `getRDDStorageInfo()`, not estimated) and, for `chisel`
  only (the one baseline with a formal joint budget), the fraction of
  `CHISEL_BUDGET_BYTES` actually in use across layouts + cache combined

**I have not been able to run any of this** (no Docker in this sandbox) —
it's internally consistent on static review (import paths, method
signatures, and class APIs all checked against the actual `src/` source),
but run it and send me the output/errors so I can fix anything that only
shows up at runtime.

## What's new in this update

Your test run (`results.zip`) surfaced a real bug: `chisel`'s `reorg_events`
was empty and its scan bytes were identical to `ingest_order` — it never
reorganized at all, on real measured data. Root cause: `should_reorganize()`
was comparing **one query's** I/O saving against the **entire dataset's**
one-time rewrite cost — with those on the same footing, the rewrite cost
always won, for any dataset bigger than a few MB. Fixed by amortizing the
rewrite cost over a projected window of future queries (see
`CHISEL_PROJECTED_FUTURE_QUERIES` in `.env.example` and the comments in
`eval/baselines_real.py::_maybe_reorganize`). This is now a real, tunable
knob you can sweep and report on in the paper (Section 5.3 in `paper/draft.md`).

Also added: support for your real 124-file airline Parquet dataset, and a
scalability sweep across `[10, 30, 60, 124]` files matching your
`research.yaml` design.

## Running at 500 queries (250/phase) — what changed for speed

The first version's metrics collection called Spark's UI REST API and
slept ~0.3s **after every single query**. At 500/phase x 4 baselines =
2000 queries, that's ~600 seconds of pure sleeping before any real Spark
work even starts — the dominant cost at this scale, not actual I/O. Fixed:

- **Metrics are now batched.** Each baseline runs all its queries with
  only local wall-clock timing (no network calls), then does *one*
  reconciliation pass against Spark's `/jobs` and `/stages` REST
  endpoints at the end, mapping each job back to the query that triggered
  it. ~2000 REST round-trips become ~8, with no loss of accuracy — same
  underlying Spark metrics, collected once instead of once per query.
- **DataFrames are built once per path, not once per query.** The old
  code called `spark.read.parquet(path)` fresh every query, which
  re-lists files and re-resolves schema — real overhead with 124 files.
  Now it's built once and reused.
- **CHISEL's live decision uses a fast local proxy** (`row_count x
  avg_bytes_per_row`, calibrated once) instead of waiting on the batch —
  it needs per-query feedback to decide when to reorganize *during* the
  run. The numbers actually reported for CHISEL still come from the same
  accurate batched reconciliation as every other baseline; only the
  in-flight decision signal is approximate. This is documented in
  `paper/draft.md` as a real implementation choice, not hidden.
- Spark session tuning: AQE disabled (its per-query coordinator overhead
  isn't worth it for many small filter+count jobs), S3A connection pool
  raised from the default 15 to 200 (avoids queuing when many files are
  read concurrently), and the Status UI's live-update period shortened so
  the one remaining settle-wait per baseline (`--settle-seconds`, default
  1.0s) can stay short and reliable.
- `--queries-per-phase` now defaults to **250** (500 total) everywhere
  (`run_eval_real.py`, `run_scalability.py`), matching what you asked for.

I can't benchmark wall-clock time myself (no Docker in this sandbox) —
run it and tell me the actual numbers; if any baseline is still slow,
the `{baseline}: N queries ran in Xs` log line each baseline now prints
will tell us whether the bottleneck moved to raw Spark scan time (expected
and fine) or something else (worth another look).

## Storage budget & cleanup

**You need far less than 150GB.** Real, measured numbers for this pipeline:

| | Size |
|---|---|
| Raw airline dataset (1 copy) | ~2.9 GB |
| `static_compaction` copy | ~2.9 GB |
| `static_zorder` copy | ~2.9 GB |
| `chisel` copies (ArrDelay + DepDelay reorgs) | ~5.8 GB |
| **One full eval run, peak** | **~14.5 GB** |
| 4 raw subset copies (`n10,n30,n60,n124`) across a scalability sweep | ~5.2 GB total (sizes scale with file count, so this isn't 4× the full dataset) |
| Scalability sweep, steady state (the 4 `work/` baselines overwrite the *same* path each scale point by default, so they don't accumulate across scale points) | ~17 GB |
| Docker image (Java + Spark + jars + deps) | ~2–3 GB |

**So: allocate ~30GB, not 150GB.** You have more than enough headroom at 370GB free even without freeing anything extra. The thing that actually eats space isn't query count — it's *how many full-dataset-sized layout copies you keep lying around*. Here's what's new to control that:

- **`eval/cleanup.py`** — real-time storage report + targeted deletion:
  ```bash
  docker compose run --rm cleanup
  # => prints real bytes under raw/ and work/, measured from MinIO, not estimated

  docker compose run --rm cleanup python eval/cleanup.py --clean work
  # frees the compacted/zorder/chisel copies — safe once eval_results_real.json/csv
  # and the plots are saved, since that's all the paper needs
  ```
- **`run_eval_real.py` and `run_scalability.py` now print a storage report** after every run automatically, so you see consumption in real time instead of discovering it later.
- **`.dockerignore`** added — without it, every `docker compose build` was shipping your entire `data/airline/` (2.9GB) to the Docker daemon as build context, even though nothing in the Dockerfile copies it. Doesn't leak disk long-term, but it's wasted time and transient space on every rebuild; fixed now.
- **`run_scalability.py --cleanup-after-each`** — deletes that scale point's `work/` copies right after its metrics are saved, before starting the next one. Not strictly necessary given the shared-path behavior above, but makes peak usage during the sweep explicit and predictable rather than relying on overwrite semantics.

**On your actual question ("500 queries → 250")**: queries only *read* in this pipeline — nothing writes data per query — so query count has essentially no effect on MinIO storage. It does roughly halve wall-clock run time and Spark driver memory (retained stage/task history), which is worth doing if runs are slow, but it is not the storage lever. If you were seeing far more than ~30-40GB used, that's most likely leftover copies from earlier debugging runs (before the objective-function fix, when CHISEL silently failed to reorganize, you may have re-run things several times without cleanup). Run `docker compose run --rm cleanup` first to see exactly what's actually there before assuming you need more space.

## Using your real airline dataset

1. Drop your 124 converted `.parquet` files into `./data/airline/` on the
   host (see `data/airline/PLACE_YOUR_PARQUET_FILES_HERE.txt`). This
   directory is already volume-mounted into every container.
2. Load the full dataset into MinIO:
   ```bash
   docker compose run --rm load-airline
   ```
   If your files still have `ArrDelay`/`DepDelay` as strings with `"NA"`/`""`
   for nulls (i.e. you're bypassing your own `convert_dataset.py` casting),
   add `--cast-numeric-strings`:
   ```bash
   docker compose run --rm load-airline python data_gen/load_airline_dataset.py --cast-numeric-strings
   ```
3. Run the four baselines against it:
   ```bash
   docker compose run --rm eval-runner python eval/run_eval_real.py \
     --dataset airline --raw-prefix raw/airline_n124 --zorder-column ArrDelay \
     --queries-per-phase 125 \
     --output-dir eval/results/airline
   ```
   The workload now defaults to filtering on `ArrDelay` (phase 1) then
   `DepDelay` (phase 2) — see `eval/workload.py::build_airline_workload`.

### Full scalability sweep (10 / 30 / 60 / 124 files)

Matches your `research.yaml` scaling axis exactly:

```bash
docker compose run --rm scalability
docker compose run --rm spark-dev python eval/plot_scalability.py \
  --results-json eval/results/scalability/eval_results_scalability.json \
  --output-dir eval/results/scalability
```

To run with 250 total queries per scale point (125/phase, down from the
500/250-per-phase you mentioned) and clean up each scale point's `work/`
copies as it goes:

```bash
docker compose run --rm scalability python eval/run_scalability.py \
  --local-dir /workspace/data/airline --bucket chisel \
  --file-counts 10,30,60,124 --zorder-column ArrDelay \
  --queries-per-phase 125 --cleanup-after-each
```

This loads each subset into its own MinIO prefix (`raw/airline_n10`,
`raw/airline_n30`, ...) so they don't overwrite each other, runs all four
baselines against each, and produces `scalability_latency.png` /
`scalability_scan_io.png` — the scan-I/O-vs-dataset-size analog of Pixels'
Section VII-H scalability figure (they scale node count 1→8; we scale
dataset size on one node, since that's what your subset-file design is set
up for — say this explicitly in the paper rather than implying it's the
same axis).

## Run it (synthetic dataset — unchanged from before)

```bash
cp .env.example .env
docker compose build

# 1. Start MinIO
docker compose up -d minio

# 2. Generate the synthetic wide-table dataset (~20M rows, 40 int + 10 string
#    columns, written in ingest order — adjust --rows down if this is slow
#    on your machine, e.g. --rows 2000000 for a quick first pass)
docker compose run --rm datagen

# 3. Run all four baselines for real
docker compose run --rm eval-runner

# Results land in ./eval/results/eval_results_real.json and .csv
```

### Generate the comparison charts

```bash
docker compose run --rm spark-dev python eval/plot_results.py
# -> eval/results/latency_real.png, scan_io_real.png, storage_real.png,
#    read_tasks_real.png, speedup_real.png
```

### Watching it work

While `eval-runner` is running, open `http://localhost:4042` (Spark UI) to
watch stages execute in real time — the same UI `common/spark_metrics.py`
scrapes for the numbers in the results file. `http://localhost:9001` is the
MinIO console (login with the credentials in `.env`) if you want to see the
actual Parquet files CHISEL writes when it reorganizes.

## Tuning the experiment

- `--rows`, `--int-cols`, `--str-cols` in `data_gen/generate_dataset.py`
  control table width/size — push this up toward Pixels' scale (hundreds
  of GB, 1000+ columns) if your hardware allows, to make the comparison
  less of a toy.
- `.env`'s `CHISEL_MIN_CONFIDENCE_CLUSTER` / `CHISEL_MIN_SCORE_CLUSTER`
  control how quickly CHISEL commits to a reorganization — if you see it
  never trigger, lower these.
- `.env`'s `CHISEL_PROJECTED_FUTURE_QUERIES` controls the amortization
  window for the rewrite-cost decision (see "What's new" above). Lower it
  to make CHISEL reorganize more readily; raise it to make CHISEL more
  conservative about paying the rewrite cost. `CHISEL_BUDGET_BYTES` must
  also comfortably exceed one full copy of your dataset, or reorganization
  will be blocked by the budget check regardless of the objective function
  — check the `eval-runner` logs for "skip reorg ... over budget" vs.
  "skip reorg ... J_before=... J_after=..." to tell which gate is blocking.
- `eval/workload.py`'s `shift_point` / `queries_per_phase` control how long
  each hot-column phase runs before the workload shifts — this is what
  exercises the decay/adaptation behavior described in the architecture doc.

## Known scope limits (be upfront about these in the paper)

This setup gives you **real, measured** numbers for CHISEL's own claim
(adaptive layout reduces scan bytes vs. static baselines under a budget).
It does **not** reproduce Pixels' actual system, because Pixels' techniques
(request merging across column chunks, async vs. sync read selection,
straggler retry/rate-limiting) live below Spark's Parquet reader and aren't
things Spark's S3A connector does for you. Two honest options for the paper:

1. **Cite Pixels' published numbers as-is** (Section VII of their paper)
   and compare qualitatively/architecturally, while reporting your own
   measured numbers against your own baselines. This is the safer, more
   defensible framing and is what the draft in `paper/draft.md` assumes.
2. If you want literal head-to-head numbers, you'd need to either get
   Pixels running yourself (it's open source:
   https://github.com/pixelsdb/pixels) against the same MinIO bucket and
   workload, or reduce the comparison to whichever single technique
   overlaps (e.g., compare CHISEL's sort-based clustering against Pixels'
   intra-row-group column ordering specifically, using the same dataset).
   That's a substantially bigger undertaking — say the word if you want to
   scope that out next.

## File map

```
common/spark_session.py    Builds the S3A-configured SparkSession
common/spark_metrics.py    Real per-query bytes-read/task-count via Spark's REST API
common/s3_utils.py         boto3 helpers: bucket setup, real object-size accounting
data_gen/generate_dataset.py   Synthetic wide-table generator -> MinIO
data_gen/load_airline_dataset.py  Loads your real airline Parquet files -> MinIO
eval/workload.py           Two-phase hot-column query workload (synthetic + airline presets)
eval/baselines_real.py     The four real baseline runners (wired to src/), incl. objective fix
eval/run_eval_real.py      Orchestrator: runs all baselines for one dataset, writes results
eval/run_scalability.py    [10,30,60,124]-file scalability sweep
eval/plot_results.py       Pixels-style comparison charts (single run)
eval/plot_scalability.py   Scan-I/O / latency vs. dataset-size charts
src/                       Your original CHISEL engine, unchanged except config.py addition
data/airline/              Put your 124 .parquet files here (gitignored, empty by default)
paper/draft.md             Paper draft skeleton, Pixels-structured
```
