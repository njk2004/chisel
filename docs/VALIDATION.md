# Repository preparation checks

Checks performed on 30 November 2026 while organizing the supplied workspace
for its initial GitHub snapshot:

| Check | Outcome |
| --- | --- |
| Python source parsing | All source files parsed successfully |
| Local Markdown links | All relative file/directory targets resolved |
| Saved JSON artifacts | All JSON files parsed successfully |
| Credential-pattern scan | No matches for GitHub tokens, AWS access key IDs, private key headers, or credential-bearing HTTP URLs in included text and ZIP members |
| Git exclusions | Local `.env`, Python environment, bytecode, caches, and raw datasets excluded |
| Existing tests | 21 passed, 1 failed, 6 skipped |

The credential scan is a bounded pattern check, not a guarantee that every
possible secret format can be recognized. `.env.example` contains only the
existing local MinIO demo credentials.

## Existing Windows test failure

Command: `python -m pytest tests -q`

Environment: Windows, Python 3.12, pytest 8.0.0, available host packages via a
local virtual environment. PySpark is absent. This is a lightweight validation
environment; the experiment runtime is the project's Docker environment.

`tests/test_core.py::test_metadata_concurrent_threads` fails with competing
writes to the metadata temporary file (`PermissionError` / `FileNotFoundError`).
On Windows, the optional `fcntl` lock is unavailable. Treat concurrent metadata
writes on Windows as a known limitation requiring investigation. The source
implementation and test were preserved for this initial research snapshot.

Six Spark-backed integration tests skipped because PySpark is absent. Docker
was not running, so full Spark/MinIO experiments and manuscript builds were not
rerun. Saved results, PDFs, figures, and submission ZIPs retain their original
contents; organizing the repository does not validate their scientific claims.

## Code-repository cleanup

The subsequent cleanup removed the manuscript directory, paper-generation and
manuscript-editing scripts, obsolete publication-development notes, and saved
LaTeX table exports. The experiment driver no longer calls the removed report
module. The confidence-interval test was removed with the reporting code it
tested; workload and Parquet-statistics tests remain.

The follow-up test run produced **20 passed, 1 failed, 6 skipped**. The failure
is the same Windows metadata-concurrency issue described above. Core CHISEL
algorithms and the measurement harness were unchanged by this cleanup.
