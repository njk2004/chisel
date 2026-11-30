# Reproducibility guide

## Environment and configuration

The Dockerfile supplies Python 3.10, Java, and the dependencies pinned in
`requirements.txt`, including PySpark 3.5.0 and PyArrow 15.0.0. The Spark builder
configures Hadoop AWS 3.3.4 and AWS SDK bundle 1.12.262. Maven access is needed
to resolve connector jars. The optional Delta baseline loads Delta Spark 3.2.0.

The MinIO image currently uses a floating `latest-dev` tag. For a reproducible
rerun, record the resolved image digest, Docker version, host CPU/RAM, and exact
Git commit alongside the output. Dependencies and image selection are preserved
from the research workspace.

Copy `.env.example` to `.env`. Paper-oriented example settings include synchronous
rewrites, 32 output partitions, file skipping, and the profiler cost model.
The Python defaults can differ, so explicitly supply configuration for a rerun.
Never commit `.env` or real cloud credentials.

## Data preparation

See [`../data/README.md`](../data/README.md). The airline CSV and converted Parquet
files are not bundled. Keep dataset identity, source citation, checksums, schema,
and conversion details with your own experiment record. A source download URL
and redistribution permission have not been established by this repository
organization task.

Run from the repository root:

```sh
python convert_dataset.py --src archive/airline.csv.shuffle --out-dir data/airline
docker compose run --rm load-airline
```

The manuscript describes 124 files and approximately 123.5 million rows. Confirm
your input matches the dataset used for the saved runs before comparing results.

## Experiment entry points

| Entry point | Role |
| --- | --- |
| `eval/run_eval_real.py` | Core comparisons, optional oracle/Delta, ablations, and parameter sweeps |
| `run_all_experiments.sh` | Resumable staged experiment driver; run inside the evaluation container |
| `eval/run_scalability.py` | Airline subset evaluation at 10, 30, 60, and 124 files |
| `eval/paper_report.py` | Tables and ablation figures from saved JSON results |
| `eval/paper_figures.py` | Extended-paper figures |
| `eval/paper_figures_final.py` | Six-page paper figures |
| `eval/cleanup.py` | Storage reports and explicitly requested cleanup |

Example full run (after starting MinIO and loading the data):

```sh
docker compose run --rm eval-runner bash run_all_experiments.sh airline 125 eval/results/reproduction raw/airline_n124
docker compose run --rm scalability python eval/run_scalability.py --local-dir /workspace/data/airline --bucket chisel --file-counts 10,30,60,124 --queries-per-phase 125 --output-dir eval/results/reproduction/scalability
```

The driver defaults to three core repeats; the saved `paper/` results contain
two core repeat directories. Available files describe the completed work,
not a guarantee that every driver stage finished. Consult
[`../eval/results/README.md`](../eval/results/README.md) for the evidence index.

The driver skips stages with existing output files. Use a fresh output directory
to rerun experiments. It also cleans CHISEL layout copies between stages; ensure
no other experiment uses the same MinIO prefixes concurrently.

## Reporting from saved results

These commands write to a new local output directory and preserve existing paper
figures. They require the reporting/plotting dependencies from `requirements.txt`.

```sh
python eval/paper_report.py --results eval/results/paper/rep1/eval_results_real.json eval/results/paper/rep2/eval_results_real.json --spread sd --out eval/results/reproduction_report
python eval/paper_figures_final.py --results-dir eval/results/paper --out eval/results/reproduction_figures
```

The first command uses standard deviation for the two saved repeats. Supply
specific ablation and sweep files using `--ablation` and `--sweep` when needed;
inspect each file's configuration before grouping runs. Some figures combine
averaged repeated runs with single-run workloads; the figure script documents
that choice. Regenerated figures are not automatically substituted into PDFs
or submission ZIPs.

## Interpreting results

Retain JSON detail, flat CSV, run metadata, and validation warnings together.
Storage-side S3A counters and Spark input bytes measure different aspects of I/O;
do not substitute one for the other. Separate query latency from setup and
rewrite time, and report the whole-column cache approximation. Earlier result
folders and ZIP exports may come from different code/configuration revisions.

The Git initial commit is a snapshot of the supplied workspace, not the original
commit used for every historical experiment. File names such as `final` or
`report_partial` are preserved labels, not a certification of publication status.
