"""Job 2 - Silver (clean and flatten).

Reads this run's bronze, keeps the latest version of each report, flattens the
drug and reaction lists with posexplode(), decodes codes, runs the data checks
and writes three tables:

    silver/reports           one row per report
    silver/report_drugs      one row per drug in a report
    silver/report_reactions  one row per reaction in a report

    spark-submit --master local[*] --driver-memory 6g \
        src/drug_safety/spark/silver_job.py --quarter 2025q2 --run-id 20261215T103000
"""

from __future__ import annotations

import logging

from drug_safety.common import settings
from drug_safety.spark import checks
from drug_safety.spark.jobs_common import Timer, base_parser, parse, setup_logging
from drug_safety.spark.session import build_spark
from drug_safety.spark.transforms import (
    build_report_drugs,
    build_report_reactions,
    build_reports,
    latest_versions,
)
from drug_safety.storage import manifests
from drug_safety.storage.lake import get_lake

log = logging.getLogger("silver_job")

ALLOWED_DRUG_ROLES = {*settings.DRUG_ROLES.values(), "unknown"}
ALLOWED_REPORTER_TYPES = {*settings.REPORTER_TYPES.values(), "unknown"}


def silver_checks(reports, drugs, reactions, min_reports: int) -> list[checks.CheckResult]:
    suspect = drugs.filter("drug_role = 'suspect'")
    return [
        checks.check_unique(reports, "safetyreportid"),
        checks.check_no_orphans(drugs, reports, "safetyreportid", "report_drugs"),
        checks.check_no_orphans(reactions, reports, "safetyreportid", "report_reactions"),
        checks.check_min_count("min_reports_per_quarter", reports.count(), min_reports),
        checks.check_share_with_child(
            reports,
            suspect,
            "safetyreportid",
            settings.MIN_SHARE_WITH_SUSPECT,
            "share_with_suspect_drug",
        ),
        checks.check_share_with_child(
            reports,
            reactions,
            "safetyreportid",
            settings.MIN_SHARE_WITH_REACTION,
            "share_with_reaction",
        ),
        checks.check_allowed_values(drugs, "drug_role", ALLOWED_DRUG_ROLES),
        checks.check_allowed_values(reports, "reporter_type", ALLOWED_REPORTER_TYPES),
        checks.check_range(reports, "patient_age_years", 0, settings.MAX_AGE_YEARS),
        checks.check_name_source(drugs),
    ]


def run(argv: list[str] | None = None) -> dict:
    parser = base_parser(__doc__.splitlines()[0])
    parser.add_argument(
        "--min-reports",
        type=int,
        default=settings.MIN_REPORTS_PER_QUARTER,
        help="fail if the quarter has fewer reports (default from settings)",
    )
    args = parse(parser, argv)
    setup_logging()
    lake = get_lake(args.lake)
    spark = build_spark("silver_job", args.master, args.driver_memory, lake.root)

    with Timer() as t:
        bronze_path = lake.spark_path(manifests.table_key("bronze_reports", args.quarter, args.run_id))
        bronze = spark.read.parquet(bronze_path)
        bronze_rows = bronze.count()

        latest = latest_versions(bronze).cache()
        reports = build_reports(latest).cache()
        drugs = build_report_drugs(latest).cache()
        reactions = build_report_reactions(latest).cache()
        report_rows = reports.count()

        raw_drug_rows = latest.selectExpr("sum(size(patient.drug)) AS n").first()["n"] or 0
        raw_reaction_rows = latest.selectExpr("sum(size(patient.reaction)) AS n").first()["n"] or 0
        drug_rows, reaction_rows = drugs.count(), reactions.count()

        results = silver_checks(reports, drugs, reactions, args.min_reports)
        check_log = checks.enforce(results)  # raises -> nothing written, nothing published

        out = {}
        for table, df in (
            ("silver_reports", reports),
            ("silver_report_drugs", drugs),
            ("silver_report_reactions", reactions),
        ):
            out[table] = lake.spark_path(manifests.table_key(table, args.quarter, args.run_id))
            df.coalesce(8).write.mode("overwrite").parquet(out[table])

        name_sources = checks.name_source_shares(drugs)
        for df in (latest, reports, drugs, reactions):
            df.unpersist()

    stats = {
        "bronze_rows": bronze_rows,
        "silver_reports": report_rows,
        "older_versions_removed": bronze_rows - report_rows,
        "silver_drugs": drug_rows,
        "silver_reactions": reaction_rows,
        "drug_rows_removed": int(raw_drug_rows) - drug_rows,
        "reaction_rows_removed": int(raw_reaction_rows) - reaction_rows,
        "drug_name_sources": name_sources,
        "checks": check_log,
        "seconds": t.seconds,
        "paths": out,
    }
    manifests.write_run_stats(args.quarter, args.run_id, "silver", stats, lake)
    log.info("silver done in %ss: %s", t.seconds, {k: stats[k] for k in list(stats)[:6]})
    return stats


if __name__ == "__main__":
    run()
