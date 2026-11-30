#!/usr/bin/env python3
"""
Reports and optionally frees the real storage consumed in MinIO. This is
the actual lever for storage usage — query count is not. Every baseline
run writes full-dataset-sized copies under work/ (static_compaction,
static_zorder, chisel_<col>); these are the only things worth deleting
once you've extracted eval_results_real.json/csv + plots, since the
numbers and charts are all you need for the paper.

Usage:
    # just show what's using space, change nothing
    python eval/cleanup.py --report-only

    # delete all reorganized/compacted copies (work/*), keep raw datasets
    # (the default and recommended cleanup between experiment runs)
    python eval/cleanup.py --clean work

    # also delete the raw dataset copies (you'll need to reload them from
    # ./data/airline/ before running eval again)
    python eval/cleanup.py --clean work,raw
"""
import argparse
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common.s3_utils import bucket_storage_report, delete_prefix, get_s3_client


def human(n_bytes: int) -> str:
    for unit in ["B", "KB", "MB", "GB", "TB"]:
        if n_bytes < 1024:
            return f"{n_bytes:.1f}{unit}"
        n_bytes /= 1024
    return f"{n_bytes:.1f}PB"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", default="chisel")
    parser.add_argument("--report-only", action="store_true")
    parser.add_argument("--clean", default="",
                         help="Comma-separated: 'work', 'raw', 'chisel' (only CHISEL's own "
                              "adaptive copies under work/chisel*, keeping static copies that "
                              "--reuse-static-layouts can reuse). "
                              "Empty = report only, same as --report-only.")
    args = parser.parse_args()

    report = bucket_storage_report(args.bucket)
    print(f"=== Storage report for bucket '{args.bucket}' ===")
    for prefix, size in report.items():
        if prefix == "_total_bytes":
            continue
        print(f"  {prefix:<10} {human(size)}")
    print(f"  {'TOTAL':<10} {human(report['_total_bytes'])}")

    targets = [t.strip() for t in args.clean.split(",") if t.strip()]
    if args.report_only or not targets:
        print("\n(no changes made — pass --clean work and/or --clean raw to free space)")
        return

    if report["_total_bytes"] == 0:
        print("Bucket is empty or does not exist yet: nothing to clean.")
        return

    client = get_s3_client()
    prefix_map = {"work": "work/", "raw": "raw/", "chisel": "work/chisel"}
    for t in targets:
        if t not in prefix_map:
            print(f"Unknown clean target '{t}', skipping (valid: work, raw, chisel)")
            continue
        prefix = prefix_map[t]
        print(f"\nDeleting everything under s3a://{args.bucket}/{prefix} ...")
        delete_prefix(args.bucket, prefix)
        print(f"Done.")

    after = bucket_storage_report(args.bucket)
    freed = report["_total_bytes"] - after["_total_bytes"]
    print(f"\nFreed {human(freed)}. New total: {human(after['_total_bytes'])}")


if __name__ == "__main__":
    main()
