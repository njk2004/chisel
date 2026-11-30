#!/usr/bin/env python3
"""
Converts archive/airline.csv.shuffle -> data/airline/*.parquet

Usage:
    python convert_dataset.py

Optional args:
    --src       Path to the .shuffle / .csv file  (default: archive/airline.csv.shuffle)
    --out-dir   Output directory for parquet files (default: data/airline)
    --chunk     Rows per parquet file              (default: 1000000)
"""

import argparse
import os
import time


def main():
    parser = argparse.ArgumentParser(description="Convert airline CSV to Parquet files")
    parser.add_argument("--src", default="archive/airline.csv.shuffle",
                        help="Path to source CSV / shuffle file")
    parser.add_argument("--out-dir", default="data/airline",
                        help="Output directory for .parquet files")
    parser.add_argument("--chunk", type=int, default=1_000_000,
                        help="Number of rows per parquet file (default: 1,000,000)")
    args = parser.parse_args()

    try:
        import pandas as pd
    except ImportError:
        print("ERROR: pandas not installed. Run:  pip install pandas pyarrow")
        raise SystemExit(1)

    try:
        import pyarrow  # noqa: F401
    except ImportError:
        print("ERROR: pyarrow not installed. Run:  pip install pandas pyarrow")
        raise SystemExit(1)

    src = args.src
    out_dir = args.out_dir

    if not os.path.exists(src):
        print(f"ERROR: source file not found: {src}")
        raise SystemExit(1)

    os.makedirs(out_dir, exist_ok=True)

    src_size_gb = os.path.getsize(src) / (1024 ** 3)
    print(f"Source : {src}  ({src_size_gb:.1f} GB)")
    print(f"Output : {out_dir}/")
    print(f"Chunk  : {args.chunk:,} rows per file")
    print("-" * 50)

    start = time.time()
    reader = pd.read_csv(
        src,
        chunksize=args.chunk,
        on_bad_lines="skip",
        low_memory=False,
        encoding="latin-1",          # airline CSVs use ISO-8859-1, not UTF-8
        encoding_errors="replace",   # safety fallback for any remaining oddities
    )

    for i, chunk in enumerate(reader):
        out_path = os.path.join(out_dir, f"part_{i:04d}.parquet")
        chunk.to_parquet(out_path, index=False)
        elapsed = time.time() - start
        print(f"  [{elapsed:6.1f}s]  Written {out_path}  ({len(chunk):,} rows)")

    total = time.time() - start
    files = [f for f in os.listdir(out_dir) if f.endswith(".parquet")]
    print("-" * 50)
    print(f"Done! {len(files)} parquet files written to '{out_dir}/' in {total:.1f}s")


if __name__ == "__main__":
    main()
