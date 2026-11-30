#!/usr/bin/env python3
"""
Loads a real, already-converted airline on-time-performance Parquet dataset
(the 124-file, ~2.9GB dataset described in your research.yaml/
convert_dataset.py pipeline) from a local directory into MinIO, in ingest
order — i.e., it does NOT sort or reshuffle the files, it just uploads them
as-is under an S3A prefix so the eval baselines can read them exactly the
way they'd read any other ingest-order table.

Place your converted .parquet files at ./data/airline/ on the host (this is
volume-mounted into the containers at /workspace/data/airline — see
docker-compose.yml). If your files still have ArrDelay/DepDelay as strings
with "NA"/"" for nulls (i.e., you're pointing this at output that skipped
your own convert_dataset.py numeric casting), pass --cast-numeric-strings
and this will cast them for you.

Scaling subsets: your research.yaml design scales over
file counts [10, 30, 60, 124]. Pass --num-files N to upload only the first
N files (sorted by filename) under a prefix that encodes N, so you can run
the full scalability sweep without the subsets overwriting each other.
See eval/run_scalability.py for the orchestration.
"""
import argparse
import glob
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common.spark_session import build_spark_session
from common.s3_utils import ensure_bucket, delete_prefix, prefix_exists


def cast_numeric_string_columns(df, columns):
    from pyspark.sql import functions as F

    for col in columns:
        if col not in df.columns:
            continue
        dtype = dict(df.dtypes).get(col)
        if dtype == "string":
            df = df.withColumn(
                col,
                F.when((F.col(col).isNull()) | (F.col(col) == "NA") | (F.col(col) == ""), None)
                .otherwise(F.col(col).cast("double")),
            )
    return df


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--local-dir", default="/workspace/data/airline",
                         help="Directory containing the pre-converted .parquet files")
    parser.add_argument("--bucket", default="chisel")
    parser.add_argument("--prefix-template", default="raw/airline_n{n}",
                         help="Destination prefix; {n} is replaced with the file count used")
    parser.add_argument("--num-files", type=int, default=None,
                         help="Only upload the first N files (sorted by name). Omit to use all files.")
    parser.add_argument("--cast-numeric-strings", action="store_true",
                         help="Cast ArrDelay/DepDelay from string ('NA'/'' as null) to double")
    parser.add_argument("--numeric-columns", default="ArrDelay,DepDelay",
                         help="Comma-separated columns to cast if --cast-numeric-strings is set")
    parser.add_argument("--overwrite", action="store_true", default=True)
    args = parser.parse_args()

    files = sorted(glob.glob(os.path.join(args.local_dir, "*.parquet")))
    if not files:
        print(f"ERROR: no .parquet files found under {args.local_dir}", file=sys.stderr)
        print("Make sure your host ./data/airline directory is populated and mounted "
              "(see docker-compose.yml volumes for the datagen/eval-runner services).",
              file=sys.stderr)
        sys.exit(1)

    if args.num_files is not None:
        files = files[: args.num_files]

    n = len(files)
    dest_prefix = args.prefix_template.format(n=n)

    print(f"Found {len(glob.glob(os.path.join(args.local_dir, '*.parquet')))} total files, "
          f"uploading {n} of them to s3a://{args.bucket}/{dest_prefix}")

    spark = build_spark_session("chisel-load-airline")
    ensure_bucket(args.bucket)

    if prefix_exists(args.bucket, dest_prefix):
        print(f"Prefix {dest_prefix} already exists, deleting first (--overwrite)")
        delete_prefix(args.bucket, dest_prefix)

    df = spark.read.parquet(*files)

    if args.cast_numeric_strings:
        cols = [c.strip() for c in args.numeric_columns.split(",") if c.strip()]
        df = cast_numeric_string_columns(df, cols)

    dest_path = f"s3a://{args.bucket}/{dest_prefix}"
    df.write.mode("overwrite").parquet(dest_path)

    print(f"Done. Dataset available at s3a://{args.bucket}/{dest_prefix} "
          f"(num_files={n})")
    print(f"Schema:")
    df.printSchema()

    spark.stop()


if __name__ == "__main__":
    main()
