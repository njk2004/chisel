# Saved experiment results

These are historical measurement outputs supplied with the research workspace.
They are versioned alongside the implementation. Manuscript sources and their
generation scripts are excluded from the current repository.

| Directory | Contents |
| --- | --- |
| `paper/rep1/`, `paper/rep2/` | Saved core repeats and additional experiments |
| `paper/workload_agg/` | Aggregation workload comparison and related variants |
| `paper/sweeps/` | Storage-budget and projected-query-window sensitivity runs |
| `paper/scalability/` | Scalability measurement outputs |
| `paper/report/`, `paper/report_partial/` | Previously generated summary CSV and plot snapshots; LaTeX table exports removed |
| `airline/` | Earlier airline evaluation and plots |
| `scalability/` | Earlier scalability sweep and per-size outputs |
| `smoke/` | Smoke evaluation, run metadata, and validation warnings |

The name `paper/` here is a historical results label, not a manuscript folder.
It is retained to preserve paths referenced by historical run metadata.
`eval/results.zip` is a separate earlier measurement export.

JSON contains detailed per-query and nested metrics; CSV provides flat summaries.
`*_run_metadata.json` records configuration where emitted by the harness.
`*_validation_warnings.json` preserves consistency checks. Earlier outputs may
predate these files or use different metric definitions.

Do not combine differently configured runs just because their filenames match.
Write new runs to a fresh directory such as `eval/results/reproduction/` and
review files before adding them to Git. Results are intentionally tracked.

See the [reproducibility guide](../../docs/REPRODUCIBILITY.md) for experiment
commands and the [dataset guide](../../data/README.md) for the Kaggle source
converted into 124 Parquet files.
