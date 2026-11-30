#!/usr/bin/env python3
"""
Runs the full eval across increasing dataset sizes, mirroring the
[10, 30, 60, 124]-file scaling axis from your research.yaml — the same
spirit as Pixels' own scalability experiment (Section VII-H), just scaling
dataset size on one node instead of node count.

For each file count N in --file-counts, this:
  1. loads the first N airline parquet files into s3a://bucket/raw/airline_nN
     (skips loading if that prefix already has data, unless --reload)
  2. runs all four baselines against it
  3. collects everything into eval/results/scalability/eval_results_scalability.json

Run data placement first: put your 124 converted .parquet files at
./data/airline/ on the host (mounted to /workspace/data/airline).
"""
import argparse
import json
import logging
import os
import shlex
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common.s3_utils import prefix_exists, delete_prefix, bucket_storage_report

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


def run(cmd):
    logger.info(f"$ {' '.join(cmd)}")
    subprocess.run(cmd, check=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", default="chisel")
    parser.add_argument("--local-dir", default="/workspace/data/airline")
    parser.add_argument("--file-counts", default="10,30,60,124")
    parser.add_argument("--zorder-column", default="ArrDelay")
    parser.add_argument("--queries-per-phase", type=int, default=250,
                         help="250/phase = 500 total per scale point (default)")
    parser.add_argument("--settle-seconds", type=float, default=1.0)
    parser.add_argument("--output-dir", default="eval/results/scalability")
    parser.add_argument("--reload", action="store_true",
                         help="Re-upload each subset even if it already exists in MinIO")
    parser.add_argument("--cleanup-after-each", action="store_true",
                         help="Delete this scale point's work/ (compaction/zorder/chisel) copies "
                              "right after its metrics are saved, before moving to the next scale "
                              "point. Caps peak storage at ~1 scale point's worth (~15GB for the "
                              "full airline dataset) instead of accumulating all 4 (~26GB+). "
                              "Recommended unless you specifically want to inspect the written "
                              "Parquet files afterward.")
    parser.add_argument("--cleanup-raw-after-each", action="store_true",
                         help="Also delete this scale point's raw/ copy after each run (you'll "
                              "need to reload from ./data/airline/ if you rerun that scale point). "
                              "Off by default since raw copies are small relative to work/ copies.")
    parser.add_argument("--extra-args", default="",
                         help="Extra arguments passed through to eval/run_eval_real.py, e.g. "
                              "\"--seed 1 --warmup-queries 2 --workload agg\"")
    args = parser.parse_args()

    file_counts = [int(x) for x in args.file_counts.split(",") if x.strip()]
    os.makedirs(args.output_dir, exist_ok=True)

    all_results = []
    for n in file_counts:
        prefix = f"raw/airline_n{n}"
        if args.reload or not prefix_exists(args.bucket, prefix):
            run([
                "python", "data_gen/load_airline_dataset.py",
                "--local-dir", args.local_dir,
                "--bucket", args.bucket,
                "--num-files", str(n),
            ])
        else:
            logger.info(f"{prefix} already loaded, skipping (use --reload to force)")

        scale_out_dir = os.path.join(args.output_dir, f"n{n}")
        run([
            "python", "eval/run_eval_real.py",
            "--dataset", "airline",
            "--bucket", args.bucket,
            "--raw-prefix", prefix,
            "--zorder-column", args.zorder_column,
            "--queries-per-phase", str(args.queries_per_phase),
            "--settle-seconds", str(args.settle_seconds),
            "--output-dir", scale_out_dir,
            "--run-label", f"n{n}",
        ] + shlex.split(args.extra_args))

        with open(os.path.join(scale_out_dir, "eval_results_real.json")) as f:
            all_results.extend(json.load(f))

        report = bucket_storage_report(args.bucket)
        logger.info(f"Storage after n={n}: {report['_total_bytes'] / 1e9:.2f} GB total "
                    f"(raw={report.get('raw/', 0) / 1e9:.2f} GB, work={report.get('work/', 0) / 1e9:.2f} GB)")

        if args.cleanup_after_each:
            logger.info(f"Cleaning up work/ (compacted/zorder/chisel copies) for n={n}")
            delete_prefix(args.bucket, "work/")
            if args.cleanup_raw_after_each:
                logger.info(f"Cleaning up {prefix} as well")
                delete_prefix(args.bucket, prefix)

    combined_path = os.path.join(args.output_dir, "eval_results_scalability.json")
    with open(combined_path, "w") as f:
        json.dump(all_results, f, indent=2)
    logger.info(f"Wrote combined scalability results to {combined_path}")


if __name__ == "__main__":
    main()
