import os
import sys
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"
SAMPLE = FIXTURES / "sample_reports.jsonl"

# Tests never touch S3: point the lake at a local folder by default.
# Spark Python workers must use the same interpreter as the driver.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
os.environ.setdefault("LAKE_URI", str(Path(__file__).parent.parent / "lake-test"))


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("drug-safety-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse-tests")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def raw(spark):
    """The fixture read exactly like the bronze job reads landing."""
    from pyspark.sql import functions as F

    from drug_safety.spark.schemas import CORRUPT_COLUMN, RAW_READ_SCHEMA

    return (
        spark.read.schema(RAW_READ_SCHEMA)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_COLUMN)
        .json(str(SAMPLE))
        .withColumn("source_file", F.input_file_name())
        .cache()
    )


@pytest.fixture(scope="session")
def bronze(raw):
    from drug_safety.spark.transforms import split_corrupt, standardize_bronze

    good, _ = split_corrupt(raw)
    return standardize_bronze(good, "2025q2", "2026-12-14").cache()


@pytest.fixture(scope="session")
def latest(bronze):
    from drug_safety.spark.transforms import latest_versions

    return latest_versions(bronze).cache()


@pytest.fixture(scope="session")
def silver(latest):
    from drug_safety.spark.transforms import (
        build_report_drugs,
        build_report_reactions,
        build_reports,
    )

    return {
        "reports": build_reports(latest).cache(),
        "drugs": build_report_drugs(latest).cache(),
        "reactions": build_report_reactions(latest).cache(),
    }


def rows_by_id(df, key="safetyreportid"):
    return {r[key]: r for r in df.collect()}
