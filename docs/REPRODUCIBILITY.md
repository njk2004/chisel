# Reproducibility guide

## Runtime and configuration

The Dockerfile supplies Python 3.10, Java, and the dependencies in
`requirements.txt`, including PySpark 3.5.0 and PyArrow 15.0.0. The Spark builder
uses Hadoop AWS 3.3.4 and AWS SDK bundle 1.12.262. Maven access is needed for
connector jars. The optional Delta baseline loads Delta Spark 3.2.0.

MinIO currently uses a floating `latest-dev` image tag. Record the resolved
image digest, Docker version, host CPU/RAM, and exact Git commit with each run.
Copy `.env.example` to `.env`: the example explicitly selects synchronous
rewrites, 32 output partitions, file skipping, and the profiler cost model.
Python defaults can differ, so retain the exact run configuration.

## Dataset provenance

The input is [bulter22's Airline on-time Performance Data on Kaggle](https://www.kaggle.com/datasets/bulter22/airline-data),
converted locally into 124 Parquet files for these experiments. Kaggle lists
CC0: Public Domain. See the [dataset guide](../data/README.md) for source
attribution, conversion details, and file-count verification. The original
source version and file checksums have not been supplied; record them for new
runs. Download the prepared 124-file input from
[Airline Parquet on Kaggle](https://www.kaggle.com/datasets/nayan1412511410/airline-parquet)
and extract the files into `data/airline/`. CSV conversion is optional when using
this prepared dataset. Record its exact Kaggle version with each run. The
Parquet files are hosted separately and excluded from Git.

## Experiment entry points

| Entry point | Role |
| --- | --- |
| `eval/run_eval_real.py` | Core comparisons, optional oracle/Delta, ablations, and parameter sweeps |
| `run_all_experiments.sh` | Resumable core, ablation, workload, and sweep stages |
| `eval/run_scalability.py` | Airline subset evaluation at 10, 30, 60, and 124 files |
| `eval/plot_results.py` | General plots from a saved evaluation |
| `eval/plot_scalability.py` | General scalability plots |
| `eval/cleanup.py` | Storage reports and explicit cleanup |

After starting MinIO and loading the data:

```sh
docker compose run --rm eval-runner bash run_all_experiments.sh airline 125 eval/results/reproduction raw/airline_n124
docker compose run --rm scalability python eval/run_scalability.py --local-dir /workspace/data/airline --bucket chisel --file-counts 10,30,60,124 --queries-per-phase 125 --output-dir eval/results/reproduction/scalability
```

The driver defaults to three core repeats and writes to `eval/results/experiments`
when no output directory is supplied. It skips stages with existing output JSON.
Use a new output directory to rerun measurements. It cleans CHISEL layout copies
between stages; do not run another experiment against the same MinIO prefixes
concurrently. Paper-generation and manuscript-editing scripts are not included.

The saved `eval/results/paper/` directory is a historical experiment folder name;
it contains measurement runs rather than manuscript sources. It includes two
core repeat directories. Its files do not guarantee that every driver stage
completed. See the [results index](../eval/results/README.md).

## Interpreting saved outputs

Keep JSON details, flat CSV, run metadata, and validation warnings together.
Storage-side S3A counters and Spark input bytes measure different aspects of I/O.
Separate query latency from setup and rewrite time, and report the whole-column
cache approximation. Earlier result folders may use different configurations
and metric definitions.

The initial Git commit is a supplied-workspace snapshot rather than the original
code revision used by every historical run. Saved result paths and metadata are
preserved as provenance. Manuscripts and their generation scripts were removed
in the subsequent code-repository cleanup.
