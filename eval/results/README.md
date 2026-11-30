# Saved experiment results

These files are original experiment outputs supplied with the research workspace.
They are intentionally versioned alongside the implementation and paper.

| Directory | Contents |
| --- | --- |
| `paper/rep1/`, `paper/rep2/` | Saved core repeats and additional experiment files where present |
| `paper/workload_agg/` | Aggregation workload comparison and related variants |
| `paper/sweeps/` | Saved storage-budget and projected-query-window sensitivity runs |
| `paper/scalability/` | Paper-oriented scalability outputs |
| `paper/report/` | CSV/LaTeX tables and ablation plots |
| `paper/report_partial/` | Intermediate reporting snapshot retained under its original label |
| `airline/` | Earlier airline evaluation and plots |
| `scalability/` | Earlier scalability sweep and per-size outputs |
| `smoke/` | Smoke evaluation, including run metadata and validation warnings |

`eval/results.zip` is a separate earlier export and is retained for reference.

JSON contains detailed per-query and nested metrics; CSV provides flat summaries.
Files ending in `_run_metadata.json` record configuration where emitted by the
harness. Files ending in `_validation_warnings.json` preserve consistency checks.
Earlier files may predate these outputs or use different metric definitions.

Do not combine differently configured runs merely because their file names
match. The presence of results is not independent validation of the manuscript's
claims. Keep original outputs intact, and write new runs to a fresh directory
such as `eval/results/reproduction/`. Review that directory before adding it to
Git, as results are deliberately not globally ignored.

See [`../../docs/REPRODUCIBILITY.md`](../../docs/REPRODUCIBILITY.md) for commands
to rerun experiments and regenerate reports.
