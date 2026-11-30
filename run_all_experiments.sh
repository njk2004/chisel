#!/usr/bin/env bash
# run_all_experiments.sh
# =====================================================================
# Reproduces every CHISEL paper experiment. Run it inside the eval
# container so it sees MinIO and the Spark UI:
#
#   docker compose run --rm eval-runner bash run_all_experiments.sh
#
# Positional args (all optional):
#   1 dataset            (default airline)
#   2 queries per phase  (default 125 -> 375 queries, the paper's main run)
#   3 output dir         (default eval/results/paper)
#   4 raw prefix         (default raw/airline_n124)
#
# Environment knobs:
#   REPEATS=3        core comparison repeats (seeds 1..REPEATS)
#   ABL_REPEATS=1    ablation repeats (each = 9 CHISEL runs; ~5-7 h per repeat)
#   STAGES="core ablation workloads sweep report"   subset to run (runs in this order)
#   WORKLOADS="agg mixed"   extra workloads for the workloads stage
#   SWEEPS="key=value ..."  sweep points (default: W0, decay, check interval, budget)
#   MEASURED_W0="50 100"    W0 values for the measured cost model ("" = skip)
#
# Everything is resumable per stage: a stage whose output JSON already
# exists is skipped. Delete the file to rerun it.
# =====================================================================
set -euo pipefail

DATASET="${1:-airline}"
QPP="${2:-125}"
OUT="${3:-eval/results/paper}"
RAW_PREFIX="${4:-raw/airline_n124}"
REPEATS="${REPEATS:-3}"
ABL_REPEATS="${ABL_REPEATS:-1}"
STAGES="${STAGES:-core ablation workloads sweep report}"

COMMON=(--dataset "$DATASET" --raw-prefix "$RAW_PREFIX" --queries-per-phase "$QPP"
        --warmup-queries 2 --reuse-static-layouts)

echo "======================================================"
echo " CHISEL evaluation: $DATASET, $QPP queries/phase -> $OUT"
echo " repeats: core=$REPEATS ablation=$ABL_REPEATS  stages: $STAGES"
echo "======================================================"
mkdir -p "$OUT"
export CHISEL_RANDOM_SEED=42

has_stage() { [[ " $STAGES " == *" $1 "* ]]; }
clean_chisel_copies() { python eval/cleanup.py --clean chisel >/dev/null; }

# ---- 1. Core comparison (+ oracle), REPEATS seeds ----
if has_stage core; then
  for i in $(seq 1 "$REPEATS"); do
    d="$OUT/rep$i"
    if [[ -f "$d/eval_results_real.json" ]]; then echo "[core] rep$i done, skipping"; continue; fi
    echo "[core] rep$i (seed $i)"
    clean_chisel_copies
    python eval/run_eval_real.py "${COMMON[@]}" --seed "$i" --include-oracle --output-dir "$d"
  done
fi

# ---- 2. Ablations: full-CHISEL reference + each variant, one process each ----
# (A separate process per run: Spark deletes all its temp shuffle files at
# exit, so disk use cannot accumulate across runs, and a crash loses one run.)
ABLATIONS="chisel_no_cache chisel_no_sort chisel_profiler_only chisel_no_budget chisel_no_adaptation chisel_no_decay chisel_no_amortization chisel_no_file_skipping"
if has_stage ablation; then
  for i in $(seq 1 "$ABL_REPEATS"); do
    d="$OUT/rep$i"
    if [[ ! -f "$d/ablation_chisel.json" ]]; then
      echo "[ablation] rep$i reference CHISEL"
      clean_chisel_copies
      python eval/run_eval_real.py "${COMMON[@]}" --seed "$i" --baselines chisel         --results-name ablation_chisel --output-dir "$d"
    fi
    for a in $ABLATIONS; do
      if [[ -f "$d/ablation_$a.json" ]]; then echo "[ablation] rep$i $a done, skipping"; continue; fi
      echo "[ablation] rep$i $a"
      clean_chisel_copies
      python eval/run_eval_real.py "${COMMON[@]}" --seed "$i" --skip-core --ablations "$a"         --results-name "ablation_$a" --output-dir "$d"
    done
  done
fi

# ---- 3. Other workloads: aggregation queries and a mixed hot set ----
if has_stage workloads; then
  for wl in ${WORKLOADS:-agg mixed}; do
    d="$OUT/workload_$wl"
    if [[ -f "$d/eval_results_real.json" ]]; then echo "[workload] $wl done, skipping"; continue; fi
    echo "[workload] $wl"
    clean_chisel_copies
    python eval/run_eval_real.py "${COMMON[@]}" --seed 1 --workload "$wl" --output-dir "$d"
  done
fi

# ---- 4. Sensitivity sweeps (seed 1; last: longest and least essential) ----
# One process per sweep point, for the same reason as the ablations.
SWEEPS="${SWEEPS:-projected_future_queries=5 projected_future_queries=10 projected_future_queries=40 projected_future_queries=80
decay_factor=0.7 decay_factor=0.8 decay_factor=0.95
scheduler_check_interval_queries=1 scheduler_check_interval_queries=10 scheduler_check_interval_queries=25
budget_bytes=3.5G budget_bytes=4.5G budget_bytes=6G budget_bytes=12G}"
MEASURED_W0="${MEASURED_W0-50 100 150 250}"   # set to "" to skip
if has_stage sweep; then
  d="$OUT/sweeps"
  for sp in $SWEEPS; do
    name="sweep_${sp//=/_}"
    if [[ -f "$d/$name.json" ]]; then echo "[sweep] $sp done, skipping"; continue; fi
    echo "[sweep] $sp"
    clean_chisel_copies
    python eval/run_eval_real.py "${COMMON[@]}" --seed 1 --skip-core --sweep "$sp"       --results-name "$name" --output-dir "$d"
  done
  for w in $MEASURED_W0; do
    name="measured_W0_$w"
    if [[ -f "$d/$name.json" ]]; then echo "[sweep] measured W0=$w done, skipping"; continue; fi
    echo "[sweep] measured cost model, W0=$w"
    clean_chisel_copies
    CHISEL_COST_MODEL=measured python eval/run_eval_real.py "${COMMON[@]}" --seed 1 --skip-core       --sweep "projected_future_queries=$w" --run-label measured --results-name "$name" --output-dir "$d"
  done
fi

# ---- 5. Tables and figures ----
if has_stage report; then
  shopt -s nullglob
  core_files=("$OUT"/rep*/eval_results_real.json)
  abl_files=("$OUT"/rep*/ablation_*.json)
  sweep_files=("$OUT"/sweeps/sweep_*.json "$OUT"/sweeps/measured_*.json)
  python eval/paper_report.py --results "${core_files[@]}" --ablation "${abl_files[@]}" \
    --sweep "${sweep_files[@]}" --out "$OUT/report"
  for wl in ${WORKLOADS:-agg mixed}; do
    [[ -f "$OUT/workload_$wl/eval_results_real.json" ]] && \
      python eval/paper_report.py --results "$OUT/workload_$wl/eval_results_real.json" \
        --out "$OUT/workload_$wl/report"
  done
  [[ -f "$OUT/rep1/eval_results_real.json" ]] && \
    python eval/plot_results.py --results-json "$OUT/rep1/eval_results_real.json" --output-dir "$OUT/rep1"
fi

echo "======================================================"
echo " Done. Paper tables: $OUT/report"
echo "======================================================"
python eval/cleanup.py --report-only
