# CHISEL

**Adaptive, Budget-Aware Layout Reorganization for Cloud Parquet Data Lakes**

CHISEL is an experimental system that dynamically adjusts Parquet data layouts based on evolving query workloads. It integrates a time-decaying access profiler, a cost model for amortizing data rewrites, query routing mechanisms, and a unified budget management strategy for sorted layouts and cached columns. Its performance is evaluated using Apache Spark and MinIO via the S3A interface.

## Repository guide

| Path | Contents |
| --- | --- |
| [`src/`](src/) | Profiler, objective, scheduler, router, cache, metadata, and budget manager |
| [`common/`](common/) | Spark sessions, S3 access, Parquet statistics, and metrics |
| [`data_gen/`](data_gen/) | Synthetic dataset generation and airline dataset loading |
| [`eval/`](eval/) | Baselines, experiments, scalability runs, and evaluation plots |
| [`eval/results/`](eval/results/README.md) | Saved experiment outputs and run metadata where available |
| [`tests/`](tests/) | Unit tests and optional local Spark integration tests |
| [`docs/`](docs/README.md) | Run instructions, implementation fixes, and reproducibility notes |
| [`data/`](data/README.md) | Dataset source, Parquet preparation, and local placement |
| [`convert_dataset.py`](convert_dataset.py) | Airline CSV-to-Parquet conversion |
| [`run_all_experiments.sh`](run_all_experiments.sh) | Resumable experiment driver |
| [`main_legacy.py`](main_legacy.py) | Earlier entry point, preserved for reference |

## Dataset

The experiments use [Airline on-time Performance Data by bulter22 on Kaggle](https://www.kaggle.com/datasets/bulter22/airline-data),
converted locally into **124 Parquet files**. Kaggle currently lists the source
as **CC0: Public Domain**. Credit the source when using or sharing the converted
data. The raw source and Parquet files are excluded from Git.

Download the prepared **124-file Parquet dataset** from
[Airline Parquet on Kaggle](https://www.kaggle.com/datasets/nayan1412511410/airline-parquet).
Extract the `.parquet` files into `data/airline/`; no CSV conversion is needed
when using this prepared download. See [`data/README.md`](data/README.md) for
loading instructions and the optional source-conversion workflow.

## Quick start

Run commands from the repository root. Install and start Docker with Docker
Compose. Allow at least 8 GB of container memory and sufficient disk space for
the source data and rewritten layouts.

1. Create local configuration:

   ```powershell
   Copy-Item .env.example .env
   ```

   On Linux/macOS, use `cp .env.example .env`. The example contains local MinIO
   demo credentials. Put private credentials in `.env`, which is excluded from Git.

2. Build the runtime and start MinIO:

   ```sh
   docker compose build
   docker compose up -d minio
   ```

3. Place the converted files in `data/airline/`, load ten files, and run a smoke
   evaluation:

   ```sh
   docker compose run --rm load-airline python data_gen/load_airline_dataset.py --local-dir /workspace/data/airline --bucket chisel --num-files 10
   docker compose run --rm eval-runner python eval/run_eval_real.py --dataset airline --raw-prefix raw/airline_n10 --queries-per-phase 10 --baselines ingest_order,static_zorder,chisel --output-dir eval/results/local_smoke
   ```

   The airline workload has three phases: this runs 30 queries per baseline.
   The `datagen` service provides an alternative synthetic input; its default
   is 20 million rows.

## Experiments

Follow the [run guide](docs/RUN_STEPS.md) and
[reproducibility guide](docs/REPRODUCIBILITY.md). After loading all 124 files:

```sh
docker compose run --rm load-airline
docker compose run --rm eval-runner bash run_all_experiments.sh airline 125 eval/results/reproduction raw/airline_n124
```

At 125 queries per phase, the airline workload has 375 queries per baseline.
The driver runs repeated comparisons, ablations, additional workloads, and
parameter sweeps. Scalability runs separately. Full experiments can take many
hours. Write new runs to a fresh directory to preserve the saved evidence.

## Tests

With the dependencies in [`requirements.txt`](requirements.txt) installed:

```sh
python -m pytest tests -q
```

Core and evaluation-helper tests run without MinIO. Spark integration tests
require PySpark and Java and skip if either is absent. The Docker runtime uses
Python 3.10 and PySpark 3.5.0. The existing Windows metadata-concurrency failure
is documented in [`docs/VALIDATION.md`](docs/VALIDATION.md).

## Implementation scope

The Spark prototype caches whole columns rather than individual row groups.
The `pixels_style` baseline approximates compaction plus independently budgeted
caching. The implementation name `static_zorder` denotes a single-column sorted
layout; the optional `delta_zorder` baseline runs Delta Lake Z-ordering.

Assess query-time improvements together with setup and rewrite overhead,
configuration, and validation warnings. Saved outputs are historical experiment
evidence and have not been independently validated during the repository cleanup.

