# CHISEL experiments — step-by-step run guide

Run every command from PowerShell in `C:\chisel`, one at a time.
Docker Desktop must be running.

| Run | What | Time (estimate) | Needed for paper? |
|---|---|---|---|
| **A. Major** | Main comparison (2 repeats), ablations, `agg` workload, scalability | 15–19 h | **Yes** |
| **B. Sweeps** | Budget and W₀ sensitivity | 6–8 h | **Yes** (important) |
| **C. Rest** | 3rd repeat, `mixed` workload, other sweeps, measured cost model | 13–17 h | Nice to have |

Peak disk use is about 35–40 GB inside Docker. Every run cleans up after itself.
Times are extrapolated from earlier logs; the smoke test (step 3) gives the real rewrite speed.

---

## Before you start (once)

- **Windows power settings:** never sleep while plugged in.
- **Windows Update:** pause updates, so it doesn't restart overnight.
- **Docker Desktop → Settings → Resources:** at least 8 GB memory.

---

## Step 0 — Build the image (2–15 min)

```bash
docker compose build
```
Your code is mounted into the containers, so the build only makes sure the image (Java, Spark, Python packages, S3A jars) exists and is current. With a cached image it takes a couple of minutes. From scratch it takes ~10–15 min and needs internet. Do this **before** step 2: `docker builder prune` removes the build cache, so a later build would start from scratch.

## Step 1 — Start MinIO (1 min)

```bash
docker compose up -d minio
```

## Step 2 — Free space (5 min)

Deletes old layout copies in MinIO (the old code wrote them and they can't be reused), then old containers and build cache:
```bash
docker compose run --rm cleanup python eval/cleanup.py --clean work
```
```bash
docker container prune -f
```
```bash
docker builder prune -f
```
**Never run `docker volume prune`.** It deletes MinIO's volume, including the raw data.

The report printed by the first command should show `raw/` at ~2.9 GB (≈ 6 GB if the 10/30/60-file subsets are loaded).

## Step 2b — Check the data is loaded (1 min)

```bash
docker compose run --rm eval-runner python -c "from common.s3_utils import prefix_size_bytes as p; [print(x, round(p('chisel', 'raw/' + x + '/') / 1e9, 2), 'GB') for x in ['airline_n124', 'airline_n10', 'airline_n30', 'airline_n60']]"
```
Expected: `airline_n124` ≈ 2.9 GB. The 10/30/60-file subsets (≈ 0.24 / 0.7 / 1.4 GB) are optional: scalability loads any missing ones automatically.

If `airline_n124` shows **0 GB** (or step 2 said the bucket is empty / `NoSuchBucket`), MinIO's volume is fresh. Load all 124 files (this also creates the bucket) from `data\airline\` (≈ 5–10 min):
```bash
docker compose run --rm load-airline
```
If `airline_n10` is 0, the smoke test needs it. Load it with the command under step 3.

## Step 3 — Smoke test (15–20 min, wait for it)

```bash
docker compose run --rm eval-runner python eval/run_eval_real.py --dataset airline --raw-prefix raw/airline_n10 --queries-per-phase 10 --baselines ingest_order,static_zorder,chisel --output-dir eval/results/smoke
```
If it says there is no data at `raw/airline_n10`, load it first and repeat step 3:
```bash
docker compose run --rm load-airline python data_gen/load_airline_dataset.py --local-dir /workspace/data/airline --bucket chisel --num-files 10
```

**Check before going on:**
- [ ] It finished with no `Traceback` / `ERROR`.
- [ ] There is **no** `S3A statistics unavailable` warning.
- [ ] The `=== DISK after ... Spark temp X GB ===` lines show X near 0.
- [ ] `eval/results/smoke/eval_results_real.json` has numbers (not `null`) for `storage_bytes_read`.
- [ ] Write down the `reorg COMPLETED ... dur=XXXs` value. Above ~1500 s means everything will take longer.

If any box fails, stop and send the output.

---

## Step 4 — Run A: major portion (15–19 h, background)

```bash
docker compose run -d --name chisel-full eval-runner bash -c "REPEATS=2 WORKLOADS=agg STAGES='core ablation workloads report' bash run_all_experiments.sh && python eval/run_scalability.py --local-dir /workspace/data/airline --bucket chisel --file-counts 10,30,60 --queries-per-phase 125 --output-dir eval/results/paper/scalability --cleanup-after-each --extra-args '--seed 1 --warmup-queries 2 --baselines ingest_order,static_zorder,pixels_style,chisel'"
```

(No `--rm`: the container is kept after it exits, so its logs survive even if the run fails. Remove it with `docker rm chisel-full` before starting it again.)

Check that it started:
```bash
docker logs --tail 30 chisel-full
```
You should see `[core] rep1 (seed 1)` and `=== Running: ingest_order ===`. Leave the PC on.

The scalability run only covers 10/30/60 files. The 124-file point is core repeat 1 (same queries and seed).

## Step 5 — Monitor or check Run A

Is it still running?
```bash
docker ps
```
Latest progress:
```bash
docker logs --tail 30 chisel-full
```
Disk usage over time (should stay flat-ish, Spark temp near 0):
```bash
docker logs chisel-full 2>&1 | Select-String "DISK after" | Select-Object -Last 10
```

When `chisel-full` is gone from `docker ps`, Run A is done. Check the results:

| Folder | Contents |
|---|---|
| `eval\results\paper\report\` | `table_main`, `table_steady`, `table_phase`, `table_cost`, `table_ablation` (`.csv` + `.tex`), `fig_ablation.png` |
| `eval\results\paper\workload_agg\report\` | Pixels-Style vs CHISEL on aggregation queries |
| `eval\results\paper\rep1\`, `rep2\` | Raw results + figures (`fig*.png` in `rep1`) |
| `eval\results\paper\scalability\n10, n30, n60\` | Scalability results |

---

## Step 6 — Run B: budget + W₀ sweeps (6–8 h)

Start this after Run A has finished:
```bash
docker compose run -d --name chisel-sweeps eval-runner env SWEEPS="projected_future_queries=5 projected_future_queries=10 projected_future_queries=40 projected_future_queries=80 budget_bytes=3.5G budget_bytes=4.5G budget_bytes=6G budget_bytes=12G" MEASURED_W0="" STAGES="sweep report" bash run_all_experiments.sh
```
Adds `eval\results\paper\report\table_sweep.csv`. The W₀ = 20 and 8 GiB points come from the main run.

---

## Step 7 — Run C: everything else (13–17 h)

After Run B. Finished parts are skipped automatically:
```bash
docker compose run -d --name chisel-rest eval-runner env REPEATS=3 STAGES="core workloads sweep report" bash run_all_experiments.sh
```
This adds:
- core repeat 3 (it first rebuilds the 124-file static copies, ≈ 45 min)
- the `mixed` workload
- decay and check-interval sweeps
- the measured cost model

To also get confidence intervals on the ablations (+5–7 h), put `ABL_REPEATS=2` after `env` and add `ablation` to `STAGES`.

---

## If something goes wrong

| Problem | Fix |
|---|---|
| Run crashed or PC restarted | `docker compose up -d minio`, then start the **same** command again. Finished stages, repeats and variants are skipped; only the interrupted one restarts. (The scalability part of Run A restarts from 10 files but reuses loaded data.) |
| `container name "chisel-full" is already in use` | `docker rm -f chisel-full`, then start again |
| Need to stop a run | `docker stop chisel-full` (resume later as above) |
| Disk keeps growing / Spark temp in the `DISK after` lines keeps rising | Stop the run and send me the last `DISK after` lines |
| Check MinIO storage any time | `docker compose run --rm cleanup` |
| Regenerate tables from whatever has finished | `docker compose run --rm eval-runner env STAGES=report bash run_all_experiments.sh` |

---

## What to send me afterwards

- The whole `eval\results\paper\report\` folder
- `eval\results\paper\workload_agg\report\`
- `eval\results\paper\scalability\` (the `n*\eval_results_real.json` files)
- Any `table_sweep.csv`
- The smoke-test `dur=` value

I'll use them to update the paper's tables, results, ablation, sensitivity and scalability sections, plus the abstract and conclusion. Background on all code changes is in [IMPROVEMENTS.md](IMPROVEMENTS.md).

---

## Extra runs for the paper (equal-budget cache + Delta Lake Z-order)

Needs Docker set up (steps 0-2b) with `raw/airline_n124` loaded. One background
command runs all three, one after another (~3.5-4 h, disk stays under ~25 GB):

1. Compact+Cache with an 8 GiB cache on the agg workload (equal-memory fairness check)
2. Delta Lake 3.2.0 table Z-ordered on ArrDelay, DepDelay, Distance, shift workload
3. The same Delta table (reused) on the agg workload

```bash
docker compose run -d --name chisel-extra -e CHISEL_PIXELS_CACHE_BUDGET_BYTES=8589934592 eval-runner bash -c "python eval/run_eval_real.py --dataset airline --raw-prefix raw/airline_n124 --queries-per-phase 125 --warmup-queries 2 --seed 1 --workload agg --baselines pixels_style --results-name agg_cache8g --output-dir eval/results/paper/workload_agg && python eval/run_eval_real.py --dataset airline --raw-prefix raw/airline_n124 --queries-per-phase 125 --warmup-queries 2 --seed 1 --skip-core --include-delta-zorder --reuse-static-layouts --results-name delta_zorder --output-dir eval/results/paper/rep1 && python eval/run_eval_real.py --dataset airline --raw-prefix raw/airline_n124 --queries-per-phase 125 --warmup-queries 2 --seed 1 --workload agg --skip-core --include-delta-zorder --reuse-static-layouts --results-name delta_zorder --output-dir eval/results/paper/workload_agg"
```

Results: `workload_agg\agg_cache8g.json`, `rep1\delta_zorder.json`, `workload_agg\delta_zorder.json`.
The Delta jar (io.delta:delta-spark_2.12:3.2.0) is downloaded from Maven Central
the first time, so the container needs internet access.
