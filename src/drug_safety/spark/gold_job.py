"""Job 3 - Gold (answer).

Reads this run's silver for the quarter and writes 5 gold tables to
gold/<table>/quarter=<q>/run_id=<run_id>/. ``reaction_signals`` covers the last
4 quarters: this run's quarter plus the other published quarters (read through
their manifests), so it always uses the latest published version of each.

    spark-submit --master local[*] --driver-memory 6g \
        src/drug_safety/spark/gold_job.py --quarter 2025q2 --run-id 20261215T103000
"""

from __future__ import annotations

import logging
from functools import reduce
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from drug_safety.common import settings
from drug_safety.ingest.quarters import quarter_key
from drug_safety.spark import gold
from drug_safety.spark.jobs_common import Timer, base_parser, parse, setup_logging
from drug_safety.spark.session import build_spark
from drug_safety.storage import manifests
from drug_safety.storage.lake import Lake, get_lake

log = logging.getLogger("gold_job")

SILVER = ("silver_reports", "silver_report_drugs", "silver_report_reactions")


def signal_window(quarter: str, published: list[str], size: int | None = None) -> list[str]:
    """The newest ``size`` quarters among the published ones plus this run's."""
    size = size or settings.SIGNAL_WINDOW_QUARTERS
    return sorted({quarter, *published}, key=quarter_key)[-size:]


def read_silver(spark: SparkSession, lake: Lake, quarter: str, run_id: str | None) -> dict[str, DataFrame]:
    """This run's silver (run_id given) or the published silver (run_id None)."""
    out = {}
    for table in SILVER:
        path = (
            lake.spark_path(manifests.table_key(table, quarter, run_id))
            if run_id
            else manifests.published_path(table, quarter, lake)
        )
        out[table] = spark.read.parquet(path)
    return out


def explain_string(df: DataFrame, mode: str = "formatted") -> str:
    jvm = df.sparkSession._jvm
    return jvm.org.apache.spark.sql.api.python.PythonSQLUtils.explainString(df._jdf.queryExecution(), mode)


def run(argv: list[str] | None = None) -> dict:
    parser = base_parser(__doc__.splitlines()[0])
    parser.add_argument("--explain-out", default=None, help="save the reaction_signals plan here")
    args = parse(parser, argv)
    setup_logging()
    lake = get_lake(args.lake)
    spark = build_spark("gold_job", args.master, args.driver_memory, lake.root)

    with Timer() as t:
        current = read_silver(spark, lake, args.quarter, args.run_id)
        reports = current["silver_reports"].cache()
        drugs = current["silver_report_drugs"].cache()
        reactions = current["silver_report_reactions"].cache()

        published = [q for q in manifests.list_published(lake) if q != args.quarter]
        window = signal_window(args.quarter, published)
        log.info("reaction_signals window: %s", window)
        frames = {t: [] for t in SILVER}
        for q in window:
            data = current if q == args.quarter else read_silver(spark, lake, q, None)
            for table in SILVER:
                frames[table].append(data[table])
        multi = {t: reduce(DataFrame.unionByName, dfs) for t, dfs in frames.items()}

        signals = gold.reaction_signals(
            multi["silver_reports"], multi["silver_report_drugs"], multi["silver_report_reactions"]
        )
        signals = signals.withColumn("window_quarters", F.lit(",".join(window)))

        tables = {
            "gold_drug_safety_summary": gold.drug_safety_summary(reports, drugs),
            "gold_drug_top_reactions": gold.drug_top_reactions(reports, drugs, reactions),
            "gold_reaction_signals": signals,
            "gold_manufacturer_summary": gold.manufacturer_summary(reports, drugs),
            "gold_quarterly_overview": gold.quarterly_overview(reports, drugs),
        }
        if args.explain_out:
            Path(args.explain_out).parent.mkdir(parents=True, exist_ok=True)
            plan = explain_string(signals).replace(lake.spark_path(""), "<LAKE_ROOT>/")
            Path(args.explain_out).write_text(plan.replace(lake.root, "<LAKE_ROOT>"))
            log.info("saved reaction_signals plan to %s", args.explain_out)

        counts, paths = {}, {}
        for table, df in tables.items():
            paths[table] = lake.spark_path(manifests.table_key(table, args.quarter, args.run_id))
            df.coalesce(1).write.mode("overwrite").parquet(paths[table])
            counts[table] = spark.read.parquet(paths[table]).count()
            log.info("%-28s %8s rows", table, f"{counts[table]:,}")
        for df in (reports, drugs, reactions):
            df.unpersist()

    if counts["gold_drug_safety_summary"] == 0 or counts["gold_quarterly_overview"] != 1:
        raise RuntimeError(f"gold tables look empty: {counts}")

    stats = {"row_counts": counts, "signal_window": window, "seconds": t.seconds, "paths": paths}
    manifests.write_run_stats(args.quarter, args.run_id, "gold", stats, lake)
    log.info("gold done in %ss", t.seconds)
    return stats


if __name__ == "__main__":
    run()
