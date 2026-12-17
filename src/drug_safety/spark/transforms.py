"""Silver transforms: pure functions, DataFrame in -> DataFrame out.

Built-in Spark functions only (no Python UDFs), so the optimizer sees all logic.
"""

from __future__ import annotations

from itertools import chain

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from drug_safety.common import settings
from drug_safety.spark.schemas import CORRUPT_COLUMN, REPORT_SCHEMA


# ----------------------------------------------------------------- helpers
def code_map(mapping: dict[str, str]) -> Column:
    """A literal MAP<string,string> column for decoding FDA codes."""
    return F.create_map(*[F.lit(x) for x in chain.from_iterable(mapping.items())])


def decode(col: Column, mapping: dict[str, str], default: str = "unknown") -> Column:
    return F.coalesce(code_map(mapping)[F.trim(col)], F.lit(default))


def blank_to_null(col: Column) -> Column:
    return F.when(F.trim(col) == "", None).otherwise(col)


def normalize_name(col: Column) -> Column:
    """Upper-case, trim and collapse repeated whitespace."""
    return blank_to_null(F.upper(F.trim(F.regexp_replace(col, r"\s+", " "))))


def apply_aliases(name: Column, aliases: dict[str, str] | None = None) -> Column:
    """Merge names that openFDA splits for one ingredient (settings.DRUG_NAME_ALIASES)."""
    aliases = settings.DRUG_NAME_ALIASES if aliases is None else aliases
    if not aliases:
        return name
    return F.coalesce(code_map(aliases)[name], name)


def flag(col: Column) -> Column:
    """FDA seriousness flags: "1" = true; anything else (incl. missing) = false."""
    return F.coalesce(F.trim(col) == "1", F.lit(False))


def safe_size(col: Column) -> Column:
    return F.when(col.isNull(), F.lit(0)).otherwise(F.size(col))


# ------------------------------------------------------------------ bronze
def standardize_bronze(raw: DataFrame, quarter: str, fda_export_date: str) -> DataFrame:
    """Keep the report fields in their nested shape and add lineage columns.
    Corrupt rows must already be removed, and ``source_file`` must already be set
    (input_file_name() is empty once a frame is cached)."""
    cols = [F.col(f.name) for f in REPORT_SCHEMA.fields]
    return raw.select(
        F.lit(quarter).alias("quarter"),
        *cols,
        F.col("source_file"),
        F.current_timestamp().alias("ingested_at"),
        F.lit(fda_export_date).alias("fda_export_date"),
    )


def split_corrupt(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(good rows, corrupt rows). Needs the raw frame cached first (Spark rule)."""
    corrupt = raw.filter(F.col(CORRUPT_COLUMN).isNotNull())
    good = raw.filter(F.col(CORRUPT_COLUMN).isNull()).drop(CORRUPT_COLUMN)
    return good, corrupt


# ------------------------------------------------------------------ silver
def latest_versions(bronze: DataFrame) -> DataFrame:
    """One row per safetyreportid: highest version, then latest receiptdate."""
    w = Window.partitionBy("safetyreportid").orderBy(
        F.col("safetyreportversion").cast("int").desc_nulls_last(),
        F.col("receiptdate").desc_nulls_last(),
        F.col("source_file").desc_nulls_last(),
    )
    return bronze.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def age_in_years(age: Column, unit: Column) -> Column:
    years = age.cast("double") * code_map({k: str(v) for k, v in settings.AGE_UNIT_TO_YEARS.items()})[
        F.trim(unit)
    ].cast("double")
    return F.when((years >= 0) & (years <= settings.MAX_AGE_YEARS), F.round(years, 2)).otherwise(
        F.lit(None).cast("double")
    )


def build_reports(latest: DataFrame) -> DataFrame:
    """silver/reports: one row per report, codes decoded."""
    p = F.col("patient")
    return latest.select(
        "quarter",
        "safetyreportid",
        F.col("safetyreportversion").cast("int").alias("report_version"),
        F.to_date("receivedate", "yyyyMMdd").alias("receive_date"),
        F.to_date("receiptdate", "yyyyMMdd").alias("latest_receipt_date"),
        flag(F.col("serious")).alias("is_serious"),
        flag(F.col("seriousnessdeath")).alias("is_death"),
        flag(F.col("seriousnesshospitalization")).alias("is_hospitalization"),
        flag(F.col("seriousnesslifethreatening")).alias("is_life_threatening"),
        flag(F.col("seriousnessdisabling")).alias("is_disabling"),
        decode(F.col("primarysource.qualification"), settings.REPORTER_TYPES).alias("reporter_type"),
        F.upper(
            F.coalesce(
                blank_to_null(F.col("occurcountry")),
                blank_to_null(F.col("primarysourcecountry")),
                blank_to_null(F.col("primarysource.reportercountry")),
            )
        ).alias("country"),
        age_in_years(p["patientonsetage"], p["patientonsetageunit"]).alias("patient_age_years"),
        decode(p["patientsex"], settings.SEX_CODES).alias("patient_sex"),
        safe_size(p["drug"]).alias("drug_count"),
        safe_size(p["reaction"]).alias("reaction_count"),
        "source_file",
    )


def build_report_drugs(latest: DataFrame) -> DataFrame:
    """silver/report_drugs: one row per drug in a report (posexplode)."""
    exploded = latest.select(
        "quarter",
        "safetyreportid",
        F.posexplode("patient.drug").alias("pos", "d"),
    )
    generic = normalize_name(F.element_at("d.openfda.generic_name", 1))
    substance = normalize_name(F.col("d.activesubstance.activesubstancename"))
    product = normalize_name(F.col("d.medicinalproduct"))
    named = exploded.select(
        "quarter",
        "safetyreportid",
        (F.col("pos") + 1).alias("drug_seq"),
        apply_aliases(F.coalesce(generic, substance, product)).alias("drug_name"),
        F.when(generic.isNotNull(), "openfda_generic_name")
        .when(substance.isNotNull(), "active_substance")
        .when(product.isNotNull(), "medicinal_product")
        .alias("drug_name_source"),
        decode(F.col("d.drugcharacterization"), settings.DRUG_ROLES).alias("drug_role"),
        F.col("d.medicinalproduct").alias("medicinal_product_raw"),
        F.trim(F.element_at("d.openfda.manufacturer_name", 1)).alias("manufacturer"),
        blank_to_null(F.trim(F.col("d.drugindication"))).alias("indication"),
    ).filter(F.col("drug_name").isNotNull())
    # The same drug with the same role listed twice in one report -> keep the first.
    w = Window.partitionBy("safetyreportid", "drug_name", "drug_role").orderBy("drug_seq")
    return named.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def build_report_reactions(
    latest: DataFrame, non_side_effect_terms: frozenset[str] | None = None
) -> DataFrame:
    """silver/report_reactions: one row per reaction term in a report."""
    terms = sorted(non_side_effect_terms or settings.NON_SIDE_EFFECT_TERMS)
    exploded = latest.select(
        "quarter",
        "safetyreportid",
        F.posexplode("patient.reaction").alias("pos", "r"),
    )
    term = normalize_name(F.col("r.reactionmeddrapt"))
    rows = exploded.select(
        "quarter",
        "safetyreportid",
        (F.col("pos") + 1).alias("reaction_seq"),
        term.alias("reaction_term"),
        decode(F.col("r.reactionoutcome"), settings.REACTION_OUTCOMES).alias("reaction_outcome"),
        (~term.isin(terms)).alias("is_side_effect"),
    ).filter(F.col("reaction_term").isNotNull())
    w = Window.partitionBy("safetyreportid", "reaction_term").orderBy("reaction_seq")
    return rows.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
