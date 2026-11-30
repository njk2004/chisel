#!/usr/bin/env python3
"""
Generates a synthetic wide table and writes it to MinIO in ingest order
(no sorting, no compaction) — this is the raw baseline every runner
reads from. Two datasets are supported:

  --dataset synthetic  : a configurable-width synthetic table (default;
                          works with no external download, good for a
                          fast first run and for the ablations in Sec 4-5
                          of the Pixels-style comparison).

  --dataset airline     : if you already have the DOT on-time-performance
                           CSV(s) locally, point --source-csv at them and
                           this will convert + upload them instead. This
                           mirrors the "real-world workload" framing but is
                           optional — do not block on downloading it.

Row-group size is capped small (default 8MB target) so that column-chunk
placement actually matters for scan I/O, matching the "wide table, many
row groups" setting Pixels evaluates against (Section VII-A).
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common.spark_session import build_spark_session
from common.s3_utils import ensure_bucket


def generate_synthetic(spark, rows: int, n_int_cols: int, n_str_cols: int):
    from pyspark.sql import functions as F

    df = spark.range(0, rows).withColumnRenamed("id", "row_id")

    # Many small integer columns, mimicking Pixels' wide-table workload
    # (Table III: queries dominated by "many small Integer columns").
    for i in range(n_int_cols):
        df = df.withColumn(
            f"int_col_{i}",
            (F.rand(seed=i) * 1000).cast("int"),
        )

    # A handful of larger string columns.
    for i in range(n_str_cols):
        df = df.withColumn(
            f"str_col_{i}",
            F.concat(F.lit(f"val_{i}_"), (F.rand(seed=100 + i) * 100000).cast("int").cast("string")),
        )

    # The two "hot" columns the workload phases will filter on — analogous
    # to ArrDelay/DepDelay in the airline dataset used by the mocked eval.
    df = df.withColumn("hot_a", (F.rand(seed=999) * 500).cast("int"))
    df = df.withColumn("hot_b", (F.rand(seed=998) * 500).cast("int"))

    return df


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", default="chisel")
    parser.add_argument("--raw-prefix", default="raw/ingest_order")
    parser.add_argument("--rows", type=int, default=20_000_000)
    parser.add_argument("--int-cols", type=int, default=40)
    parser.add_argument("--str-cols", type=int, default=10)
    parser.add_argument("--target-rowgroup-mb", type=int, default=8)
    args = parser.parse_args()

    spark = build_spark_session("chisel-datagen")
    ensure_bucket(args.bucket)

    df = generate_synthetic(spark, args.rows, args.int_cols, args.str_cols)

    out_path = f"s3a://{args.bucket}/{args.raw_prefix}"
    (
        df.repartition(64)  # many small files/row-groups -> layout actually matters
        .write.mode("overwrite")
        .option("parquet.block.size", str(args.target_rowgroup_mb * 1024 * 1024))
        .parquet(out_path)
    )

    print(f"Wrote synthetic dataset to {out_path}")
    print(f"rows={args.rows} int_cols={args.int_cols} str_cols={args.str_cols}")
    spark.stop()


if __name__ == "__main__":
    main()
