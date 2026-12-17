"""Gold transforms: the tables that answer the question.

Only **suspect** drugs are counted (the drugs the reporter thinks caused the
problem). A report counts once per drug, even if the drug was listed twice.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from drug_safety.common import settings


def suspect_drugs(drugs: DataFrame) -> DataFrame:
    """(quarter, safetyreportid, drug_name, manufacturer) for suspect drugs, one row
    per report and drug."""
    return (
        drugs.filter(F.col("drug_role") == "suspect")
        .groupBy("quarter", "safetyreportid", "drug_name")
        .agg(F.first("manufacturer", ignorenulls=True).alias("manufacturer"))
    )


def _share(part: str, whole: str) -> F.Column:
    return F.round(F.col(part) / F.col(whole), 4)


# --------------------------------------------------------------------------
def drug_safety_summary(reports: DataFrame, drugs: DataFrame, min_reports: int | None = None) -> DataFrame:
    """Grain: quarter x drug."""
    min_reports = min_reports or settings.MIN_DRUG_REPORTS_FOR_RANK
    flags = reports.select("safetyreportid", "is_serious", "is_death", "is_hospitalization")
    summary = (
        suspect_drugs(drugs)
        .join(flags, "safetyreportid")
        .groupBy("quarter", "drug_name")
        .agg(
            F.countDistinct("safetyreportid").alias("reports"),
            F.countDistinct(F.when(F.col("is_serious"), F.col("safetyreportid"))).alias("serious_reports"),
            F.countDistinct(F.when(F.col("is_death"), F.col("safetyreportid"))).alias("deaths"),
            F.countDistinct(F.when(F.col("is_hospitalization"), F.col("safetyreportid"))).alias(
                "hospitalizations"
            ),
        )
        .withColumn("serious_share", _share("serious_reports", "reports"))
    )
    # Drugs with >= min_reports always sort before the rest by report count, so
    # ranking everything and blanking the small ones equals ranking only eligible
    # drugs. For serious reports the eligible drugs are ranked in their own group.
    ranked = summary.withColumn("_eligible", F.col("reports") >= min_reports)
    by_reports = Window.partitionBy("quarter").orderBy(F.desc("reports"))
    by_serious = Window.partitionBy("quarter", "_eligible").orderBy(F.desc("serious_reports"))
    return ranked.select(
        "quarter",
        "drug_name",
        "reports",
        "serious_reports",
        "serious_share",
        "deaths",
        "hospitalizations",
        F.when(F.col("_eligible"), F.rank().over(by_reports)).alias("rank_by_reports"),
        F.when(F.col("_eligible"), F.rank().over(by_serious)).alias("rank_by_serious_reports"),
    )


# --------------------------------------------------------------------------
def drug_top_reactions(
    reports: DataFrame,
    drugs: DataFrame,
    reactions: DataFrame,
    min_reports: int | None = None,
    top_n: int | None = None,
) -> DataFrame:
    """Grain: quarter x drug x reaction. Side-effect terms only, top N per drug."""
    min_reports = min_reports or settings.MIN_DRUG_REPORTS_FOR_RANK
    top_n = top_n or settings.TOP_REACTIONS_PER_DRUG
    sd = suspect_drugs(drugs).select("quarter", "safetyreportid", "drug_name")
    drug_totals = (
        sd.groupBy("quarter", "drug_name")
        .agg(F.countDistinct("safetyreportid").alias("drug_reports"))
        .filter(F.col("drug_reports") >= min_reports)
    )
    side_effects = reactions.filter("is_side_effect").select("safetyreportid", "reaction_term")
    pairs = (
        sd.join(side_effects, "safetyreportid")
        .groupBy("quarter", "drug_name", "reaction_term")
        .agg(F.countDistinct("safetyreportid").alias("reports"))
    )
    w = Window.partitionBy("quarter", "drug_name").orderBy(F.desc("reports"), "reaction_term")
    return (
        pairs.join(F.broadcast(drug_totals), ["quarter", "drug_name"])
        .withColumn("share_of_drug_reports", _share("reports", "drug_reports"))
        .withColumn("rank_in_drug", F.row_number().over(w))
        .filter(F.col("rank_in_drug") <= top_n)
        .select(
            "quarter",
            "drug_name",
            "reaction_term",
            "reports",
            "drug_reports",
            "share_of_drug_reports",
            "rank_in_drug",
        )
    )


# --------------------------------------------------------------------------
def latest_report_per_id(reports: DataFrame) -> DataFrame:
    """Across quarters, a report id is kept only in its newest quarter."""
    w = Window.partitionBy("safetyreportid").orderBy(F.desc("quarter"))
    return (
        reports.select("quarter", "safetyreportid")
        .withColumn("_rn", F.row_number().over(w))
        .filter("_rn = 1")
        .drop("_rn")
    )


def reaction_signals(
    reports: DataFrame,
    drugs: DataFrame,
    reactions: DataFrame,
    min_reports: int | None = None,
) -> DataFrame:
    """Grain: drug x reaction over the given quarters (the last 4 published).

    signal_ratio (PRR) = (a / (a+b)) / (c / (c+d))
        a = reports with the drug AND the reaction
        b = reports with the drug, without the reaction
        c = reports with the reaction, without the drug
        d = reports with neither
    "How many times more often is this reaction reported with this drug than
    with all other drugs?" The universe is every report with a suspect drug.
    """
    min_reports = min_reports or settings.MIN_SIGNAL_REPORTS
    keep = latest_report_per_id(reports)  # (quarter, id) to keep
    sd = (
        suspect_drugs(drugs)
        .join(keep, ["quarter", "safetyreportid"], "left_semi")
        .select("safetyreportid", "drug_name")
        .distinct()
    )
    universe = sd.select("safetyreportid").distinct()
    total_reports = universe.count()
    rx = (
        reactions.filter("is_side_effect")
        .join(keep, ["quarter", "safetyreportid"], "left_semi")
        .join(universe, "safetyreportid", "left_semi")
        .select("safetyreportid", "reaction_term")
        .distinct()
    )
    drug_totals = sd.groupBy("drug_name").agg(F.count("*").alias("drug_reports"))
    reaction_totals = rx.groupBy("reaction_term").agg(F.count("*").alias("reaction_reports"))
    pairs = (
        sd.join(rx, "safetyreportid")
        .groupBy("drug_name", "reaction_term")
        .agg(F.count("*").alias("reports"))
        .filter(F.col("reports") >= min_reports)
    )
    n = F.lit(total_reports).cast("long")
    a = F.col("reports")
    drug_n = F.col("drug_reports")
    c = F.col("reaction_reports") - a
    share_with = a / drug_n
    share_without = c / (n - drug_n)
    se_log = F.sqrt(1 / a - 1 / drug_n + 1 / c - 1 / (n - drug_n))
    ratio = F.when(c > 0, share_with / share_without)
    return (
        # drug_totals and reaction_totals are small: broadcast them to every task.
        pairs.join(F.broadcast(drug_totals), "drug_name")
        .join(F.broadcast(reaction_totals), "reaction_term")
        .select(
            "drug_name",
            "reaction_term",
            "reports",
            "drug_reports",
            "reaction_reports",
            n.alias("total_reports"),
            F.round(share_with, 4).alias("share_with_drug"),
            F.round(share_without, 6).alias("share_without_drug"),
            F.round(ratio, 3).alias("signal_ratio"),
            F.round(F.when(c > 0, F.exp(F.log(ratio) - 1.96 * se_log)), 3).alias("signal_ratio_lower_95"),
        )
    )


# --------------------------------------------------------------------------
def manufacturer_summary(reports: DataFrame, drugs: DataFrame) -> DataFrame:
    """Grain: quarter x manufacturer (openFDA's first manufacturer for the drug)."""
    sd = suspect_drugs(drugs).filter(F.col("manufacturer").isNotNull())
    flags = reports.select("safetyreportid", "is_serious", "is_death")
    joined = sd.join(flags, "safetyreportid")
    totals = (
        joined.groupBy("quarter", "manufacturer")
        .agg(
            F.countDistinct("safetyreportid").alias("reports"),
            F.countDistinct(F.when(F.col("is_serious"), F.col("safetyreportid"))).alias("serious_reports"),
            F.countDistinct(F.when(F.col("is_death"), F.col("safetyreportid"))).alias("deaths"),
            F.countDistinct("drug_name").alias("drugs"),
        )
        .withColumn("serious_share", _share("serious_reports", "reports"))
    )
    w = Window.partitionBy("quarter", "manufacturer").orderBy(F.desc("drug_reports"), "drug_name")
    top = (
        joined.groupBy("quarter", "manufacturer", "drug_name")
        .agg(F.countDistinct("safetyreportid").alias("drug_reports"))
        .withColumn("_rn", F.row_number().over(w))
        .filter("_rn = 1")
        .select(
            "quarter",
            "manufacturer",
            F.col("drug_name").alias("top_drug"),
            F.col("drug_reports").alias("top_drug_reports"),
        )
    )
    return totals.join(top, ["quarter", "manufacturer"]).select(
        "quarter",
        "manufacturer",
        "reports",
        "serious_reports",
        "serious_share",
        "deaths",
        "drugs",
        "top_drug",
        "top_drug_reports",
    )


# --------------------------------------------------------------------------
def quarterly_overview(reports: DataFrame, drugs: DataFrame) -> DataFrame:
    """Grain: quarter. All reports (not only those with a suspect drug)."""
    with_suspect = drugs.filter(F.col("drug_role") == "suspect").select("safetyreportid").distinct()
    r = reports.join(with_suspect.withColumn("_has_suspect", F.lit(True)), "safetyreportid", "left")
    total = F.count("*")
    aggs = [
        total.alias("reports"),
        F.sum(F.col("is_serious").cast("int")).alias("serious_reports"),
        F.sum(F.col("is_death").cast("int")).alias("deaths"),
        F.sum(F.col("is_hospitalization").cast("int")).alias("hospitalizations"),
        F.sum(F.coalesce(F.col("_has_suspect"), F.lit(False)).cast("int")).alias("reports_with_suspect_drug"),
        F.round(F.avg(F.col("is_serious").cast("double")), 4).alias("serious_share"),
        F.round(F.avg(F.coalesce(F.col("country") == "US", F.lit(False)).cast("double")), 4).alias(
            "share_us"
        ),
        F.round(F.avg((F.col("country").isNotNull() & (F.col("country") != "US")).cast("double")), 4).alias(
            "share_non_us"
        ),
        F.round(F.avg(F.col("country").isNull().cast("double")), 4).alias("share_country_unknown"),
    ]
    for reporter in [*settings.REPORTER_TYPES.values(), "unknown"]:
        name = reporter.replace(" ", "_")
        is_reporter = F.col("reporter_type") == reporter
        aggs.append(F.round(F.avg(is_reporter.cast("double")), 4).alias(f"share_{name}"))
        # serious share among this reporter type's reports
        aggs.append(
            F.round(F.avg(F.when(is_reporter, F.col("is_serious").cast("double"))), 4).alias(
                f"serious_share_{name}"
            )
        )
    return r.groupBy("quarter").agg(*aggs)
