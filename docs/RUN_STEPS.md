# Running CHISEL experiments

Run commands from the repository root with Docker running. Use at least 8 GB
of container memory and allow disk space for raw data and rewritten layouts.
Full experiments can take many hours; the smoke test is the first check.

## 1. Configure and start the runtime

```powershell
Copy-Item .env.example .env
docker compose build
docker compose up -d minio
```

## 2. Prepare and load the dataset

Download the [prepared Parquet dataset](https://www.kaggle.com/datasets/nayan1412511410/airline-parquet)
and extract its 124 `.parquet` files into `data/airline/`. See the
[dataset guide](../data/README.md) for verification and optional conversion from
the original CSV source.

Load ten files for a smoke test:

```sh
docker compose run --rm load-airline python data_gen/load_airline_dataset.py --local-dir /workspace/data/airline --bucket chisel --num-files 10
docker compose run --rm eval-runner python eval/run_eval_real.py --dataset airline --raw-prefix raw/airline_n10 --queries-per-phase 10 --baselines ingest_order,static_zorder,chisel --output-dir eval/results/local_smoke
```

Inspect errors and validation warnings in the saved results before longer runs.

## 3. Run comparisons, ablations, workloads, and sweeps

Load all 124 files, then run the staged experiment driver:

```sh
docker compose run --rm load-airline
docker compose run --rm eval-runner bash run_all_experiments.sh airline 125 eval/results/reproduction raw/airline_n124
```

The airline workload has three phases, totaling 375 queries per baseline at
125 queries per phase. The driver's stages are `core`, `ablation`, `workloads`,
and `sweep`. To select stages and repeats:

```sh
docker compose run --rm -e REPEATS=2 -e WORKLOADS=agg -e STAGES="core ablation workloads" eval-runner bash run_all_experiments.sh airline 125 eval/results/reproduction raw/airline_n124
```

Existing stage outputs are skipped. Use a fresh output directory for a new run.

## 4. Run scalability separately

```sh
docker compose run --rm scalability python eval/run_scalability.py --local-dir /workspace/data/airline --bucket chisel --file-counts 10,30,60,124 --queries-per-phase 125 --output-dir eval/results/reproduction/scalability
```

## 5. Plot or inspect outputs

```sh
docker compose run --rm eval-runner python eval/plot_results.py --results-json eval/results/reproduction/rep1/eval_results_real.json --output-dir eval/results/reproduction/plots
```

Retain detailed JSON, summary CSV, run metadata, and validation warnings. Review
rewrite costs together with query latency and storage reads. See the
[reproducibility guide](REPRODUCIBILITY.md) for interpretation and provenance.

For a read-only storage usage report:

```sh
docker compose run --rm cleanup
```

Use the cleanup script's explicit options only after confirming which prefixes
may be deleted. MinIO's Docker volume contains the uploaded raw data.
