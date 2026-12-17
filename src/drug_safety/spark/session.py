"""The one place that builds a SparkSession (local mode + s3a settings)."""

from __future__ import annotations

import glob
import os
import sys

from pyspark.sql import SparkSession

from drug_safety.common import settings


def _s3_jars() -> list[str]:
    """hadoop-aws + AWS SDK bundle jars for laptop runs.

    In the Docker image they are copied into PySpark's own jars/ folder, so nothing
    is needed there. On a laptop, ``scripts/get_s3_jars.sh`` downloads them to
    ./jars (or set S3_JARS_DIR)."""
    jar_dir = os.environ.get("S3_JARS_DIR", os.path.join(os.getcwd(), "jars"))
    return sorted(glob.glob(os.path.join(jar_dir, "*.jar")))


def build_spark(
    app_name: str,
    master: str | None = None,
    driver_memory: str | None = None,
    lake_root: str | None = None,
) -> SparkSession:
    lake_root = lake_root or settings.lake_uri()
    # Python workers must run the same Python as the driver (venv vs system Python).
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master or os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.driver.memory", driver_memory or os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "32"))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.parquet.compression.codec", "snappy")
        # Keep Spark's scratch files and Derby metastore out of the repo.
        .config("spark.local.dir", os.environ.get("SPARK_LOCAL_DIR", "/tmp/spark-local"))
        .config("spark.sql.warehouse.dir", os.environ.get("SPARK_WAREHOUSE", "/tmp/spark-warehouse"))
    )

    if lake_root.startswith("s3"):
        jars = _s3_jars()
        if jars:
            builder = builder.config("spark.jars", ",".join(jars))
        builder = (
            builder.config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            # Credentials: AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY env vars,
            # ~/.aws/credentials, or an instance role (default AWS chain).
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "com.amazonaws.auth.DefaultAWSCredentialsProviderChain",
            )
            .config("spark.hadoop.fs.s3a.endpoint.region", settings.AWS_REGION)
            .config("spark.hadoop.fs.s3a.fast.upload", "true")
            .config("spark.hadoop.fs.s3a.connection.maximum", "64")
            # Keep directory markers: fewer DELETE calls outside the run folders.
            .config("spark.hadoop.fs.s3a.directory.marker.retention", "keep")
            # Commit algorithm v2: fewer slow S3 renames when Parquet files are committed.
            .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
        )
        if settings.S3_ENDPOINT_URL:  # MinIO / LocalStack / moto
            builder = (
                builder.config("spark.hadoop.fs.s3a.endpoint", settings.S3_ENDPOINT_URL)
                .config("spark.hadoop.fs.s3a.path.style.access", "true")
                .config(
                    "spark.hadoop.fs.s3a.connection.ssl.enabled",
                    str(settings.S3_ENDPOINT_URL.startswith("https")).lower(),
                )
            )
        else:
            builder = builder.config(
                "spark.hadoop.fs.s3a.endpoint", f"s3.{settings.AWS_REGION}.amazonaws.com"
            )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    return spark
