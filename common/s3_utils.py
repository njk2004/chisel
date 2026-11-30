"""
Small boto3 wrapper around MinIO for storage-footprint accounting
(the "S" term in CHISEL's objective, and the "storage_overhead_bytes"
metric in the eval output). This is real object-store accounting, not a
constant-factor estimate.
"""
import json
import os
import boto3
from botocore.client import Config


def get_s3_client():
    endpoint = os.getenv("CHISEL_S3_ENDPOINT", "http://minio:9000")
    access_key = os.getenv("CHISEL_S3_ACCESS_KEY", "admin")
    secret_key = os.getenv("CHISEL_S3_SECRET_KEY", "password")
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def ensure_bucket(bucket: str):
    client = get_s3_client()
    existing = [b["Name"] for b in client.list_buckets().get("Buckets", [])]
    if bucket not in existing:
        client.create_bucket(Bucket=bucket)


def prefix_size_bytes(bucket: str, prefix: str) -> int:
    """Total bytes of all objects under a prefix — real storage footprint,
    used for storage_overhead_bytes instead of a formula like `0.1 * total`."""
    client = get_s3_client()
    total = 0
    paginator = client.get_paginator("list_objects_v2")
    try:
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                total += obj["Size"]
    except client.exceptions.NoSuchBucket:
        return 0   # empty MinIO (fresh volume): nothing stored yet
    return total


def prefix_exists(bucket: str, prefix: str) -> bool:
    client = get_s3_client()
    resp = client.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
    return resp.get("KeyCount", 0) > 0


def bucket_storage_report(bucket: str, top_level_prefixes=("raw/", "work/")) -> dict:
    """Real, measured storage breakdown for the whole bucket — what's
    actually taking up space right now, not an estimate. Used to print a
    storage report after every run so you can see consumption and decide
    whether to clean up, instead of guessing."""
    client = get_s3_client()
    report = {}
    total = 0
    for prefix in top_level_prefixes:
        size = prefix_size_bytes(bucket, prefix)
        report[prefix] = size
        total += size
    report["_total_bytes"] = total
    return report


def delete_prefix(bucket: str, prefix: str):
    client = get_s3_client()
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        keys = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if keys:
            client.delete_objects(Bucket=bucket, Delete={"Objects": keys})


def put_json(bucket: str, key: str, obj) -> None:
    get_s3_client().put_object(Bucket=bucket, Key=key, Body=json.dumps(obj).encode("utf-8"))


def get_json(bucket: str, key: str):
    """Returns the parsed object, or None if the key does not exist."""
    client = get_s3_client()
    try:
        body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
    except client.exceptions.NoSuchKey:
        return None
    except Exception:
        return None
    return json.loads(body.decode("utf-8"))
