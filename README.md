# CHISEL

**Adaptive, Budget-Aware Layout Reorganization for Cloud Parquet Data Lakes**

Research code and publication artifacts for CHISEL, a prototype that adapts
Parquet layouts to changing query workloads. CHISEL combines a decaying access
profiler, an amortized rewrite objective, query routing, and joint budget
management for sorted layouts and cached columns. The evaluation uses Apache
Spark and MinIO through S3A.

## Repository guide

| Path | Contents |
| --- | --- |
| [`src/`](src/) | CHISEL profiler, objective, scheduler, router, cache, metadata, and budget manager |
| [`common/`](common/) | Spark sessions, S3 access, Parquet statistics, and metric collection |
| [`data_gen/`](data_gen/) | Synthetic dataset generation and airline dataset loading |
| [`eval/`](eval/) | Baselines, experiments, scalability runs, plots, and reporting |
| [`eval/results/`](eval/results/README.md) | Saved experiment outputs, tables, figures, and run metadata where available |
| [`paper/`](paper/README.md) | LaTeX manuscripts, PDFs, figures, and submission ZIPs |
| [`tests/`](tests/) | Unit tests and optional local Spark integration tests |
| [`docs/`](docs/README.md) | Detailed run instructions, implementation history, and reproducibility notes |
| [`data/`](data/README.md) | Instructions for supplying datasets locally |
| [`convert_dataset.py`](convert_dataset.py) | Airline CSV-to-Parquet conversion |
| [`run_all_experiments.sh`](run_all_experiments.sh) | Resumable paper experiment driver |
| [`main_legacy.py`](main_legacy.py) | Earlier entry point, preserved for reference |

## Quick start

Run commands from the repository root. Install Docker Desktop / Docker Engine
with Docker Compose, start Docker, and allow at least 8 GB of container memory
for the airline experiments. Dataset storage and layout rewrites also require
substantial free disk space; see the [run guide](docs/RUN_STEPS.md).

1. Create a local environment file:

   ```powershell
   Copy-Item .env.example .env
   ```

   On Linux/macOS, use `cp .env.example .env`. The example contains local MinIO
   demo credentials. Configure credentials in `.env` for your own environment;
   `.env` is excluded from Git. The paper settings explicitly disable async
   reorganization and use 32 output partitions.

2. Build the runtime and start object storage:

   ```sh
   docker compose build
   docker compose up -d minio
   ```

3. Supply the airline data as described in [`data/README.md`](data/README.md),
   then load a small subset and run a smoke evaluation:

   ```sh
   docker compose run --rm load-airline python data_gen/load_airline_dataset.py --local-dir /workspace/data/airline --bucket chisel --num-files 10
   docker compose run --rm eval-runner python eval/run_eval_real.py --dataset airline --raw-prefix raw/airline_n10 --queries-per-phase 10 --baselines ingest_order,static_zorder,chisel --output-dir eval/results/local_smoke
   ```

   The airline workload has three phases, so this smoke run has 30 queries per
   baseline. For synthetic data, the `datagen` service generates and uploads a
   dataset; its default is 20 million rows, so inspect its settings first.

## Reproducing the paper experiments

Follow [`docs/REPRODUCIBILITY.md`](docs/REPRODUCIBILITY.md) and the detailed
[`docs/RUN_STEPS.md`](docs/RUN_STEPS.md). After loading all airline files, the
experiment driver can be launched with:

```sh
docker compose run --rm load-airline
docker compose run --rm eval-runner bash run_all_experiments.sh airline 125 eval/results/reproduction raw/airline_n124
```

At 125 queries per phase, the three-phase airline workload has 375 queries per
baseline. The driver covers repeated core runs, ablations, additional workloads,
parameter sweeps, and reports. Run scalability separately as described in the
reproducibility guide. Full experiments can take many hours.

Saved paper-run outputs are in [`eval/results/paper/`](eval/results/paper/).
Use a new output directory for reproduction to preserve the original evidence.
Existing files are research artifacts from earlier runs; this repository setup
does not imply that those experiments have been rerun or independently validated.

## Tests

With the Python dependencies in [`requirements.txt`](requirements.txt) installed:

```sh
python -m pytest tests -q
```

The core and evaluation-helper tests run without MinIO. Spark integration tests
require PySpark and Java and skip if either is absent. The Docker runtime uses
Python 3.10 and PySpark 3.5.0.

The initial Windows check produced 21 passes, one existing metadata-concurrency
failure, and six skipped Spark tests. See [`docs/VALIDATION.md`](docs/VALIDATION.md).

## Paper and implementation scope

Start with the [paper artifact index](paper/README.md) for the six-page and
extended manuscripts. The Spark prototype caches whole columns rather than
individual row groups. The `pixels_style` baseline is a compaction-plus-cache
approximation with an independent cache budget. The implementation name
`static_zorder` denotes a single-column sorted layout; the optional
`delta_zorder` baseline runs Delta Lake Z-ordering.

The manuscript discusses both query-time benefits and substantial rewrite cost.
Assess saved results together with their configuration, validation warnings,
and rewrite overhead. Historical development notes are preserved in
[`docs/DEVELOPMENT_NOTES.md`](docs/DEVELOPMENT_NOTES.md).
