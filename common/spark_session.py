"""
Builds a real PySpark session configured to talk to MinIO over the S3A
connector. This replaces the MockSparkContext used by the old eval harness —
every read/write here is a genuine Parquet I/O operation against an S3-style
object store, exactly the class of system Pixels targets.
"""
import os
from pyspark.sql import SparkSession

# Versions must match: pyspark 3.5.0 ships with Hadoop 3.3.4 client libs.
HADOOP_AWS_VERSION = "3.3.4"
AWS_SDK_VERSION = "1.12.262"


# Delta Lake 3.2.0 is "built on Apache Spark 3.5" (Delta release notes); 3.3.0
# needs Spark 3.5.3, newer releases Spark 4. Only loaded when a Delta baseline runs.
DELTA_PACKAGE = "io.delta:delta-spark_2.12:3.2.0"


def delta_enabled() -> bool:
    return os.getenv("CHISEL_ENABLE_DELTA", "false").lower() == "true"


def build_spark_session(app_name: str = "chisel-eval") -> SparkSession:
    endpoint = os.getenv("CHISEL_S3_ENDPOINT", "http://minio:9000")
    access_key = os.getenv("CHISEL_S3_ACCESS_KEY", "admin")
    secret_key = os.getenv("CHISEL_S3_SECRET_KEY", "password")

    builder = (
        SparkSession.builder.appName(app_name)
        # local[*] used every host core (11 concurrent sort tasks) against a 3GB
        # heap, which OOMs on the sorted rewrite. Cap it; override with SPARK_MASTER.
        .master(os.getenv("SPARK_MASTER", "local[4]"))
        .config(
            "spark.jars.packages",
            f"org.apache.hadoop:hadoop-aws:{HADOOP_AWS_VERSION},"
            f"com.amazonaws:aws-java-sdk-bundle:{AWS_SDK_VERSION}"
            + (f",{DELTA_PACKAGE}" if delta_enabled() else ""),
        )
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config(
            "spark.hadoop.fs.s3a.path.style.access",
            os.getenv("CHISEL_S3_PATH_STYLE", "true").lower(),
        )
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem",
        )
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        # Small, fixed block/split sizes so "number of read tasks" is a
        # meaningful, comparable proxy for "number of GetObject requests"
        # across baselines (mirrors the request-count metric Pixels reports).
        .config("spark.hadoop.fs.s3a.block.size", "8388608")
        .config("spark.sql.files.maxPartitionBytes", "8388608")
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.ui.showConsoleProgress", "false")
        # --- Speed, for 500+ queries/phase runs ---
        # AQE's coordinator adds real overhead per query when each query is
        # tiny (a filter+count); with ~2000 total queries across 4
        # baselines that overhead is worth avoiding. Off by default here;
        # this doesn't change what's being measured (scan bytes/latency),
        # just removes a fixed per-query planning tax.
        .config("spark.sql.adaptive.enabled", "false")
        # S3A's default connection pool (15) can bottleneck when Spark's
        # local[*] executor issues many concurrent GetObject/LIST calls
        # against a 124-file dataset; raise it so requests queue less.
        .config("spark.hadoop.fs.s3a.connection.maximum", "200")
        .config("spark.hadoop.fs.s3a.threads.max", "64")
        # Make the Status REST API (what common/spark_metrics.py reads)
        # reflect completed stages/jobs with less lag, so the one
        # settle_seconds wait per baseline can stay short and reliable.
        # Needs an explicit unit: a bare "20" is parsed in the config's native
        # unit (nanoseconds), not milliseconds.
        .config("spark.ui.liveUpdate.period", "20ms")
        .config("spark.ui.retainedJobs", "4000")
        .config("spark.ui.retainedStages", "8000")
        # --- Memory: enough for sorting/writing the full 2.9 GB airline dataset ---
        # Docker is limited to 8GB total RAM. We allocate 3GB to the Spark driver 
        # (which acts as both driver and executor in local mode), leaving ~5GB for MinIO/OS/Python.
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.memory.fraction", "0.8")
        .config("spark.memory.storageFraction", "0.3")
        # Shuffle files of finished rewrites are deleted only when their JVM
        # objects are garbage-collected; GC every 5 min (default 30 min) so
        # they cannot pile up in a long run.
        .config("spark.cleaner.periodicGC.interval", "5min")
        # (Spark spills sorts/shuffles to disk by default; the old
        # spark.sql.shuffle.spill key doesn't exist in Spark 3.x and was ignored.)
    )

    if delta_enabled():
        # Session settings from the Delta Lake quick start (docs.delta.io).
        builder = (
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            # Needed for VACUUM ... RETAIN 0 HOURS after OPTIMIZE, so the
            # measured storage is the Z-ordered copy only (single writer, safe).
            .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
