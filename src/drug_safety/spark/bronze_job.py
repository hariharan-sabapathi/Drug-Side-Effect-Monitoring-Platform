"""Job 1 - Bronze (standardize).

Reads landing JSON Lines with the explicit nested schema, keeps the report
fields in their nested shape, adds lineage columns, checks counts and writes
Parquet to bronze/reports/quarter=<q>/run_id=<run_id>/.

    spark-submit --master local[*] --driver-memory 6g \
        src/drug_safety/spark/bronze_job.py --quarter 2025q2 --run-id 20261215T103000 \
        --export-date 2026-12-14 --expected-count 326854
"""

from __future__ import annotations

import logging

from pyspark.sql import functions as F

from drug_safety.common import settings
from drug_safety.ingest.download import jsonl_glob
from drug_safety.spark import checks
from drug_safety.spark.jobs_common import Timer, base_parser, parse, setup_logging
from drug_safety.spark.schemas import CORRUPT_COLUMN, RAW_READ_SCHEMA
from drug_safety.spark.session import build_spark
from drug_safety.spark.transforms import split_corrupt, standardize_bronze
from drug_safety.storage import manifests
from drug_safety.storage.lake import get_lake

log = logging.getLogger("bronze_job")


def run(argv: list[str] | None = None) -> dict:
    parser = base_parser(__doc__.splitlines()[0])
    parser.add_argument("--export-date", required=True, help="FDA export date of the landing folder")
    parser.add_argument("--expected-count", type=int, required=True, help="reports landed by ingest")
    args = parse(parser, argv)
    setup_logging()
    lake = get_lake(args.lake)
    spark = build_spark("bronze_job", args.master, args.driver_memory, lake.root)

    with Timer() as t:
        source = lake.spark_path(jsonl_glob(args.quarter, args.export_date))
        log.info("reading %s", source)
        raw = (
            spark.read.schema(RAW_READ_SCHEMA)
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", CORRUPT_COLUMN)
            .json(source)
            .withColumn("source_file", F.input_file_name())
            .cache()  # Spark needs the raw frame cached to query the corrupt column
        )
        rows_read = raw.count()
        good, corrupt = split_corrupt(raw)
        corrupt_rows = corrupt.count()
        results = [
            checks.check_equal_counts("bronze_rows_equal_landing", rows_read, args.expected_count),
            checks.check_max_share("corrupt_rows_share", corrupt_rows, rows_read, settings.MAX_CORRUPT_SHARE),
            checks.check_not_null(good, "safetyreportid"),
        ]
        check_log = checks.enforce(results)

        bronze = standardize_bronze(good, args.quarter, args.export_date)
        target = lake.spark_path(manifests.table_key("bronze_reports", args.quarter, args.run_id))
        bronze.write.mode("overwrite").parquet(target)
        bronze_rows = spark.read.parquet(target).count()
        raw.unpersist()

    stats = {
        "rows_read": rows_read,
        "corrupt_rows": corrupt_rows,
        "bronze_rows": bronze_rows,
        "checks": check_log,
        "seconds": t.seconds,
        "path": target,
    }
    manifests.write_run_stats(args.quarter, args.run_id, "bronze", stats, lake)
    log.info("bronze done: %s rows in %ss -> %s", f"{bronze_rows:,}", t.seconds, target)
    return stats


if __name__ == "__main__":
    run()
