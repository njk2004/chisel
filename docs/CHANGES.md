# Fixes applied

Run `python -m pytest tests -q` (needs Java for the Spark-backed tests, which skip otherwise).

| File | Problem | Fix |
|---|---|---|
| `src/objective.py`, `src/rewriter.py` | `run_tuning_loop()` compared one query's I/O saving to the whole-dataset rewrite cost, so it **never reorganized**. `estimate_io_reduction()` also returned I/O *saved* where I/O *remaining* was expected (hotter column looked worse), used a fixed 100 bytes/row, and ran two extra full-table scans. | Amortize over `CHISEL_PROJECTED_FUTURE_QUERIES`, work in real file bytes, new helpers `estimate_per_query_io` / `amortization_window` |
| `src/rewriter.py` | Registered "benefit" = raw size − sorted size (~0), so layouts were always evicted first. Rewrote the same layout every cycle. `coalesce(4)` of the full table. Py4J errors not caught. | Benefit = amortized I/O saved; skip existing layouts (`force=True` to override); `repartitionByRange`; catch all exceptions |
| `src/objective.py::compute_objective` | Savings were *added* to cost; storage term subtracted current storage | `J = -α·saved + β·added_storage + γ·rewrite` |
| `common/spark_metrics.py` | Matched Nth Spark job to Nth query; any other job (file listing, cache `count()`, reorg write) shifted all later queries' bytes/tasks | One Spark job group per query; stages summed per group (AQE-safe); UI port read from the SparkContext instead of fixed 4040 |
| `eval/baselines_real.py` | (uses the above) | `run_query` wrapped in `query_scope()`; release Spark caches evicted during reorg allocation |
| `src/metadata_layer.py` | `_file_lock` yielded twice → `RuntimeError: generator didn't stop after throw()`; `fcntl` import broke the whole package on Windows; no reload → multi-process writes clobbered each other | Single-yield lock, optional `fcntl`, reload under lock |
| `src/cache_manager.py` | Re-putting a key left the old entry in place → size accounting drifted (tracked 50 vs actual 110 in repro) | Pop old entry first; set `last_access_time` |
| `src/budget_manager.py` | `eval()` on cache keys; Py4J delete errors uncaught | Carry tuple keys; catch `Exception` |
| `src/scheduler.py` | Hard-coded nonexistent `s3a://data-lake/...` paths; background thread died silently on first error; crashed with `rewriter=None`; `replace("raw", ...)` mangled any path containing "raw" | Configurable paths (`CHISEL_RAW_PATH`, `CHISEL_OUTPUT_BASE_PATH`), exception-safe loop, guards |
| `src/logging_config.py` | `extra={...}` fields were silently dropped from all log output; `datetime.utcnow()` deprecated | Formatters emit extras |
| `main_legacy.py` | Own Spark builder never loaded hadoop-aws → `ClassNotFoundException: S3AFileSystem`; wrong bucket/paths | Uses `common.spark_session`; `--raw-path` / `--output-base-path` |
| `common/spark_session.py` | `liveUpdate.period=20` is parsed as 20 *ns*; dead `spark.sql.shuffle.spill` key | `20ms`; removed; `SPARK_DRIVER_MEMORY` override |
| `requirements.txt` | `pyarrow==15.0.0` is built for NumPy 1.x; unpinned numpy can resolve to 2.x | `numpy>=1.22.4,<2` |
