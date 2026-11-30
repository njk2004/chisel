# CHISEL: Adaptive, Budget-Aware Layout Reorganization for Cloud Parquet Data Lakes

> **Status: draft skeleton.** Sections marked `[[TODO: fill after running
> eval-runner]]` need the real numbers from `eval/results/eval_results_real.json`
> once you've run the Docker/MinIO/Spark evaluation described in the README.
> Do not fill these with the old mocked numbers from `results.zip`.

## Abstract

`[[TODO — 150-200 words once results are in. Should state: (1) the problem
(static layouts don't track workload drift under a storage budget), (2) what
CHISEL does (profiler + objective-function-gated reorganization + budgeted
eviction), (3) the headline measured result, e.g. "CHISEL reduces scan I/O
by Nx over ingest-order Parquet and adapts to a workload shift within K
queries, while static clustering approaches cannot adapt at all", (4) that
it is evaluated against real object storage (MinIO) rather than a
cost-model simulation.]]`

## 1. Introduction

- Data lakes on cloud object storage (S3-compatible) commonly store Parquet
  in ingest order or with a single static sort/clustering key chosen once
  at table-creation time (cite Delta Lake OPTIMIZE ZORDER, Iceberg sort
  orders).
- Real workloads shift which columns are hot over time (cite Pixels' own
  observation of query-pattern evolution, Section VI-C "Adaptive Storage
  Optimization"; also cite the wide-table workload study [15] Pixels
  builds on).
- Static approaches face a dilemma: sort for today's hot column and pay for
  it when the workload shifts, or don't sort and pay I/O forever.
- **Contribution 1**: A lightweight, decay-based profiler that tracks which
  columns are actually being filtered on, without requiring an offline
  workload trace.
- **Contribution 2**: A multi-term objective function (I/O savings vs.
  storage cost vs. rewrite cost) that gates reorganization decisions,
  avoiding thrash.
- **Contribution 3**: A unified storage budget spanning both persisted
  layouts and cache entries, with benefit-per-byte eviction.
- **Scope statement** (important — see comparison framing below): CHISEL
  operates at the layout-decision layer (what to sort, when, under what
  budget). It does not implement a cloud-object-storage I/O engine — it
  runs on top of whatever Parquet reader/writer and object-store client
  the query engine already uses (here, Spark + Hadoop S3A). This is
  intentionally a different, complementary layer to systems like Pixels,
  which optimize the I/O engine itself (request merging, adaptive
  sync/async reads, straggler mitigation) underneath a fixed layout
  policy. Section 6 discusses this positioning in detail.

## 2. Background

### 2.1 Static layout approaches
Ingest-order Parquet, one-shot compaction, one-shot Z-order/sort clustering.
Each is a baseline in our evaluation (Section 5).

### 2.2 Cloud object storage I/O characteristics
Summarize (with citation) the first-byte-latency and request-count
sensitivity of S3-like storage that motivates systems like Pixels and
Starling — this is *background/related work*, not something CHISEL itself
addresses; be careful not to imply CHISEL solves this (see Section 6).

### 2.3 The reorganization decision problem
Formalize: given a query workload distribution that may drift, a storage
budget B, and a rewrite cost, when is it worth creating a new physical
layout copy?

## 3. CHISEL Design

*(Reuse content from `chisel_architecture_and_algorithm.md` — it's already
well-structured. Recommended subsections, each with the corresponding
Mermaid diagram converted to a paper-style figure:)*

- 3.1 Architecture overview (Fig. 1 = your Section 1 diagram)
- 3.2 Profiler and decay mechanism (Section 6 of the arch doc)
- 3.3 Objective function and decision rule (Section 5 of the arch doc)
- 3.4 Budget management and eviction (Section 7 of the arch doc)
- 3.5 Scheduler modes: periodic vs. ingest-synchronized (Section 8)
- 3.6 The reorganization algorithm (pseudocode, Section 4.2 of the arch doc)

## 4. Implementation

- Built on PySpark + Parquet, targeting S3-compatible object storage via
  Hadoop's S3A connector (tested against MinIO).
- Metadata layer, budget manager, cache manager as in `src/`.
- State: describe the evaluation harness itself as an implementation
  contribution — real per-query I/O measurement via Spark's Status REST
  API (`common/spark_metrics.py`), since this is what makes Section 5's
  numbers trustworthy rather than modeled.

## 5. Evaluation

### 5.1 Experimental setup
`[[TODO: fill in exact numbers from your run]]`
- Environment: Docker Compose, MinIO (S3-compatible), Spark 3.5.0 local mode
  with N cores, M GB RAM — *[[fill in your host machine's specs]]*.
- Dataset: **U.S. DOT Bureau of Transportation Statistics Airline On-Time
  Performance dataset**, `[[n_files]]` of 124 Parquet files (~2.9GB total,
  Snappy-compressed), loaded via `data_gen/load_airline_dataset.py`. This is
  a real, published dataset (same family as the wide-table workload Pixels'
  own related work [15] draws from), not synthetic — state the file count
  used for the headline numbers, and report the full `[10,30,60,124]`
  scalability sweep separately (Section 5.6).
  *(If you also ran the synthetic generator for any ablations, describe
  that separately and label it clearly as synthetic — don't mix the two
  without saying which is which.)*
- Workload: two phases of range-filter queries on two different "hot"
  columns — `ArrDelay` (phase 1) then `DepDelay` (phase 2) — 10-minute
  windows over the delay range, 250 queries per phase (500 total),
  simulating a realistic workload shift (e.g., an ops dashboard switching
  from monitoring arrival delays to departure delays).
- Reproducibility footprint: peak storage for one full run is ~14.5GB
  (measured, not estimated — see `eval/cleanup.py`'s report), well within
  reach of a single commodity machine; this is worth a one-line mention in
  the paper as evidence the system doesn't require specialized
  infrastructure to reproduce.
- Baselines (matching your Experimental Design, Section 7, all 4 required
  baselines plus the full system): `ingest_order`, `static_compaction`,
  `static_zorder` (fixed on `ArrDelay`), `pixels_style` (compaction + an
  independently-budgeted, independently-LRU-evicted cache — isolates the
  contribution of CHISEL's joint allocator), `chisel` (full system).
- Metrics — now covering your full Section 7 table, not a subset:
  query latency (P50/P95/mean), scan bytes (P50/P95/mean), effective read
  bandwidth (MB/s), storage overhead (bytes, layouts only),
  read-task count per query (proxy for Pixels' request-count metric, since
  Spark doesn't expose raw S3 GetObject counts directly — state this
  substitution explicitly), **cache bytes used** (real, via Spark's RDD
  storage info — not estimated), **budget utilization** (layout+cache
  bytes / budget, reported for `chisel` only, since it's the only baseline
  with a formal joint budget), **reorganization overhead** (wall-clock
  seconds + bytes written, summed per baseline, for every
  compaction/sort/cache-fill pass), and **adaptation lag** (queries elapsed
  after a workload shift before that baseline's own scan cost visibly
  drops — `null`/never for baselines that structurally cannot adapt, which
  is itself part of the finding).

### 5.2 Overall comparison
`[[TODO: insert eval_results_real.csv as a table here, one row per
baseline, columns = the metrics above]]`

`[[TODO: insert eval/results/latency_real.png and speedup_real.png]]`

**Expected narrative** (verify against your actual numbers before writing
this as fact): `static_zorder` should win on phase-1 queries (filtered on
its fixed sort column) but should show *no* improvement over `ingest_order`
in phase 2, once the workload shifts to `hot_b`. `chisel` should start like
`ingest_order` in phase 1 (before its confidence threshold fires), then
match or approach `static_zorder`'s benefit once it reorganizes, and should
*also* pick up a phase-2 benefit that `static_zorder` cannot, since it
re-profiles and can reorganize again. If your real numbers don't show this
pattern, report what actually happened — don't force the expected story.

### 5.3 Effect of the confidence/score thresholds
`[[TODO: sweep CHISEL_MIN_CONFIDENCE_CLUSTER / CHISEL_MIN_SCORE_CLUSTER,
rerun eval-runner for each, plot adaptation lag vs. threshold — this is
your version of Pixels' Fig. 12 "effects of maximum merging gap" style
sensitivity analysis]]`

### 5.4 Effect of the storage budget
`[[TODO: sweep CHISEL_BUDGET_BYTES; show the eviction policy kicking in
when budget is tight, and its effect on scan I/O]]`

### 5.5 Storage/rewrite overhead
`[[TODO: report the real bytes written per reorganization event, from
reorg_events in eval_results_real.json, and the wall-clock cost of the
rewrite itself — analogous to Pixels Section VII-K "Data Ingestion and
Column Compaction"]]`

### 5.6 Scalability with dataset size

`[[TODO: insert eval/results/scalability/scalability_latency.png and
scalability_scan_io.png, from the [10,30,60,124]-file sweep
(eval/run_scalability.py)]]`

This is the dataset-size analog of Pixels' Section VII-H (they scale
cluster nodes 1→8 at fixed per-node data size; we scale total data size on
one node). State this difference explicitly rather than implying the same
experiment. **Expected narrative to verify against real numbers**:
`ingest_order` and `static_compaction`'s scan bytes should grow roughly
linearly with file count (no pruning benefit scales with size); `chisel`
and `static_zorder` should grow more slowly on whichever column they've
clustered, since sorting improves row-group pruning regardless of table
size. If `chisel` doesn't show this because it didn't trigger a
reorganization at a given scale (check `reorg_events` in that scale
point's `eval_results_real.json`), report that plainly rather than
smoothing over it — it's a legitimate finding about the amortization
threshold's sensitivity to dataset size (see 5.3).

### 5.6b Note on measurement methodology (worth a sentence in the paper)

All reported scan-I/O and request-count numbers come from Spark's own
Status REST API (`/jobs`, `/stages`), read once per baseline after its
full query sequence completes rather than after each query — purely an
implementation optimization to make the 500-query-per-phase workload
practical to run repeatedly; it does not change what is measured, only
when it's collected. CHISEL's online reorganization *decision* (not the
reported metrics) uses a cheaper proxy — observed row count times a
once-calibrated average bytes-per-row — since that decision has to react
during the run, before the batched measurement is available. State this
plainly if asked about measurement methodology; it's a real implementation
detail, not a shortcut that affects the headline numbers.

### 5.7 Note on the reorganization decision (methodological detail worth stating)

An earlier version of the objective function compared a single query's I/O
saving directly against the entire dataset's one-time rewrite cost, which
meant reorganization essentially never triggered for any dataset larger
than a few MB — the rewrite cost term dominated regardless of how much a
sorted layout would help. We fixed this by amortizing the rewrite cost over
a projected window of `W` future queries (`CHISEL_PROJECTED_FUTURE_QUERIES`,
default 20, scaled by the profiler's confidence in the column), so the
comparison is between "total rewrite cost" and "total projected savings
over the horizon the profiler believes this column will stay hot" rather
than a single query vs. the whole table. **This is worth a sentence or two
in the paper as a real design decision** (Section 3.3), not just a bug fix
— it reflects a genuine modeling choice (how many future queries justify a
rewrite) that a reviewer would ask about anyway. Report the sensitivity of
results to `W` in Section 5.3.

## 6. Comparison with Pixels — positioning, not a head-to-head benchmark

This section should be written carefully; do not present CHISEL as
"beating" Pixels — they solve different problems and were evaluated at very
different scales (Pixels: 300GB+, TPC-H SF100, 547-query real workload,
1-8 node EC2 cluster; CHISEL here: single-node, synthetic data). Structure
this as an architectural comparison:

| Layer | Pixels | CHISEL |
|---|---|---|
| Decides *what* layout to use | Simulated-annealing column ordering (offline-ish, workload-trace-driven) [15] | Online, decay-based profiler + objective-function gate (no trace needed) |
| Decides *how* to fetch it | Request merging, adaptive sync/async reads, straggler retry, rate limiting | Delegates entirely to Spark's Parquet reader + S3A connector |
| Adapts to workload drift | New layout versions generated by a background Storage Optimizer; old versions kept, not reloaded | Same idea (profiler decay + re-triggerable reorganization), simpler mechanism |
| Storage model | Column-chunk-level layout inside PAX row groups (intra/inter-row-group) | File-level: whole-table sort + rewrite per reorganization |
| Budget awareness | Not the focus (compaction factor is fixed/tuned, not budget-gated) | Central: unified budget across layouts + cache, benefit-per-byte eviction |
| Caching | Lazy column-chunk cache, row-group granularity | Lazy column cache, **whole-column granularity** (a stated simplification — see README/Section 5.1; Spark's DataFrame API doesn't expose row-group-level cache control without a custom reader) |

**The `pixels_style` baseline (Section 5.1/5.2) is the empirical backbone
of this comparison** — it reproduces Pixels' two *mechanisms* (compaction +
lazy cache) on the same dataset/hardware as CHISEL, but deliberately
*without* a joint, budget-constrained allocator (its cache has its own
fixed, independent byte budget). The `pixels_style` vs. `chisel` numbers in
Section 5.2 are therefore a fair, controlled test of your C5 claim
("joint cache/storage allocator achieves better I/O reduction per byte of
extra storage than independently managed caching and compaction") — unlike
Pixels' own published numbers (different hardware/dataset/scale), this
comparison point *is* apples-to-apples, since both baselines run in this
same harness. Lead with this comparison when arguing novelty; treat the
Pixels-paper-numbers comparison in the rest of this section as
architectural/qualitative context, not another data point in the same table.

**Honest framing for the paper**: CHISEL's contribution (adaptive,
budget-gated *layout policy*) is complementary to Pixels' contribution
(fetch-time I/O optimization for a *given* layout). A system combining
both — CHISEL deciding when/what to reorganize, Pixels-style I/O scheduling
executing the reads — is a natural future-work statement (Section 8), not
something this paper claims to have already built or benchmarked.

If reviewers will expect literal numbers next to Pixels': report Pixels'
own published numbers (Table III, Figs. 9-15) as reference points in prose
only, cited to their ICDE'22 paper — do not put them in the same result
table as your measured numbers, since the hardware, dataset, and workload
all differ. Mixing them in one table implies a controlled comparison that
didn't happen.

## 7. Related Work

- Cloud-native layout optimization: Pixels [cite], the column-ordering
  work it builds on [15], Delta Lake / Iceberg / Hudi's own
  OPTIMIZE/compaction/sort features.
- Adaptive/self-tuning storage: Rainbow [39] (cited by Pixels — adaptive
  layout for wide tables, close in spirit to CHISEL's profiler+decay idea;
  worth a direct comparison paragraph since it's the closest prior work to
  CHISEL specifically, closer than Pixels is).
- Budgeted/cost-aware physical design: data cracking, data skipping,
  classic auto-partitioning (AutoPart, Hill-climb, Genetic — all cited in
  Pixels Section IV-A) as prior art for the *decision* problem, distinct
  from Pixels' I/O-engine contribution.

## 8. Conclusion and Future Work

`[[TODO once results are final]]` — likely: real measured evidence that
adaptive, budget-gated reorganization beats static alternatives under
workload drift; honest statement of scale/scope limits vs. production
systems; future work = combining CHISEL's decision layer with a
Pixels-style I/O scheduling layer underneath it.

---

## Appendix: reproducing the results in this draft

```
docker compose build
docker compose up -d minio
docker compose run --rm datagen
docker compose run --rm eval-runner
docker compose run --rm spark-dev python eval/plot_results.py
```

All numbers in Section 5 must come from `eval/results/eval_results_real.json`
produced by this pipeline — not from `results.zip`, which came from the
mocked harness and does not reflect real execution.
