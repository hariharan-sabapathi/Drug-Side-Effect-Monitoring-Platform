"""Project settings.

Every value can be overridden with an environment variable, so the same code
runs on a laptop, in the Airflow container and in CI. Nothing secret lives here:
AWS credentials are read by boto3 / s3a from the standard AWS variables.
"""

from __future__ import annotations

import os


def _env(name: str, default: str) -> str:
    value = os.environ.get(name)
    return value if value not in (None, "") else default


# --------------------------------------------------------------------------
# Data lake location
# --------------------------------------------------------------------------
# LAKE_URI decides where the lake lives:
#   s3://<bucket>            -> Amazon S3 (boto3 for Python, s3a:// for Spark)
#   /absolute/local/path     -> a local folder (handy for tests and dry runs)
# If LAKE_URI is not set, BUCKET_NAME is used to build s3://<BUCKET_NAME>.
AWS_REGION = _env("AWS_REGION", "us-east-1")
# Optional: a custom S3 endpoint (MinIO, LocalStack, moto). Leave empty for AWS.
S3_ENDPOINT_URL = _env("S3_ENDPOINT_URL", "")


def lake_uri() -> str:
    """The lake root, read at call time so tests can point it elsewhere."""
    bucket = _env("BUCKET_NAME", "")
    return _env("LAKE_URI", f"s3://{bucket}" if bucket else "./lake").rstrip("/")


DATASET = "drug_events"

LANDING_PREFIX = f"landing/{DATASET}"
MANIFEST_PREFIX = f"_manifests/{DATASET}"
RUN_STATS_PREFIX = f"{MANIFEST_PREFIX}/runs"
CHANGES_LOG_KEY = f"{MANIFEST_PREFIX}/changes.jsonl"

# Logical table name -> layer folder. Physical layout is
#   <layer>/<table>/quarter=<q>/run_id=<run_id>/part-*.parquet
TABLES = {
    "bronze_reports": "bronze/reports",
    "silver_reports": "silver/reports",
    "silver_report_drugs": "silver/report_drugs",
    "silver_report_reactions": "silver/report_reactions",
    "gold_drug_safety_summary": "gold/drug_safety_summary",
    "gold_drug_top_reactions": "gold/drug_top_reactions",
    "gold_reaction_signals": "gold/reaction_signals",
    "gold_manufacturer_summary": "gold/manufacturer_summary",
    "gold_quarterly_overview": "gold/quarterly_overview",
}
GOLD_TABLES = [t for t in TABLES if t.startswith("gold_")]

# --------------------------------------------------------------------------
# Source (openFDA)
# --------------------------------------------------------------------------
FDA_INDEX_URL = _env("FDA_INDEX_URL", "https://api.fda.gov/download.json")
FDA_API_URL = _env("FDA_API_URL", "https://api.fda.gov/drug/event.json")
HTTP_TIMEOUT_S = int(_env("HTTP_TIMEOUT_S", "300"))
DOWNLOAD_RETRIES = int(_env("DOWNLOAD_RETRIES", "3"))
INGEST_WORKERS = int(_env("INGEST_WORKERS", "3"))

# Only quarters from START_QUARTER onwards are processed and checked for changes.
START_QUARTER = _env("START_QUARTER", "2025q4")

# --------------------------------------------------------------------------
# Data checks (set from the Phase 0 profile, see README "Data Issues")
# --------------------------------------------------------------------------
MAX_CORRUPT_SHARE = float(_env("MAX_CORRUPT_SHARE", "0.0001"))  # 0.01 %
MIN_REPORTS_PER_QUARTER = int(_env("MIN_REPORTS_PER_QUARTER", "250000"))
MIN_SHARE_WITH_SUSPECT = float(_env("MIN_SHARE_WITH_SUSPECT", "0.95"))
MIN_SHARE_WITH_REACTION = float(_env("MIN_SHARE_WITH_REACTION", "0.99"))
MAX_AGE_YEARS = 120

# --------------------------------------------------------------------------
# Gold thresholds
# --------------------------------------------------------------------------
MIN_DRUG_REPORTS_FOR_RANK = int(_env("MIN_DRUG_REPORTS_FOR_RANK", "100"))
MIN_SIGNAL_REPORTS = int(_env("MIN_SIGNAL_REPORTS", "20"))
TOP_REACTIONS_PER_DRUG = int(_env("TOP_REACTIONS_PER_DRUG", "10"))
SIGNAL_WINDOW_QUARTERS = int(_env("SIGNAL_WINDOW_QUARTERS", "4"))
KEEP_RUNS = int(_env("KEEP_RUNS", "2"))

# --------------------------------------------------------------------------
# Code lists
# --------------------------------------------------------------------------
# drugcharacterization. "4" (drug not administered, E2B R3) appears on ~0.01% of drugs.
DRUG_ROLES = {"1": "suspect", "2": "concomitant", "3": "interacting", "4": "not administered"}
REPORTER_TYPES = {
    "1": "doctor",
    "2": "pharmacist",
    "3": "other health professional",
    "4": "lawyer",
    "5": "consumer",
}
SEX_CODES = {"1": "male", "2": "female", "0": "unknown"}
REACTION_OUTCOMES = {
    "1": "recovered",
    "2": "recovering",
    "3": "not recovered",
    "4": "recovered with sequelae",
    "5": "fatal",
    "6": "unknown",
}
# patientonsetageunit -> factor to convert to years
AGE_UNIT_TO_YEARS = {
    "800": 10.0,  # decade
    "801": 1.0,  # year
    "802": 1.0 / 12.0,  # month
    "803": 7.0 / 365.25,  # week
    "804": 1.0 / 365.25,  # day
    "805": 1.0 / (365.25 * 24.0),  # hour
}

# Normalized drug names that openFDA's matching splits from the same active
# ingredient. Found in Phase 0: Ozempic/Rybelsus reports are matched to the generic
# name "ORAL SEMAGLUTIDE", Wegovy reports to "SEMAGLUTIDE". Keep this list short and
# evidence-based: every entry must be visible in the data.
DRUG_NAME_ALIASES = {
    "ORAL SEMAGLUTIDE": "SEMAGLUTIDE",
}

# Reaction terms that describe how a product was used, a device problem, an exposure,
# or that nothing happened - not something that happened to the body. Built from the
# top terms of the Phase 0 profile plus their close relatives. Body reactions such as
# OVERDOSE, TOXICITY TO VARIOUS AGENTS or DRUG INTERACTION stay side effects.
NON_SIDE_EFFECT_TERMS = frozenset(
    {
        "DRUG INEFFECTIVE",
        "DRUG INEFFECTIVE FOR UNAPPROVED INDICATION",
        "OFF LABEL USE",
        "PRODUCT USE IN UNAPPROVED INDICATION",
        "PRODUCT USE ISSUE",
        "INAPPROPRIATE SCHEDULE OF PRODUCT ADMINISTRATION",
        "PRODUCT DOSE OMISSION ISSUE",
        "PRODUCT DOSE OMISSION IN ERROR",
        "DRUG DOSE OMISSION BY DEVICE",
        "INCORRECT DOSE ADMINISTERED",
        "WRONG TECHNIQUE IN PRODUCT USAGE PROCESS",
        "WRONG TECHNIQUE IN DEVICE USAGE PROCESS",
        "PRODUCT STORAGE ERROR",
        "DEVICE DELIVERY SYSTEM ISSUE",
        "DEVICE ISSUE",
        "INTENTIONAL PRODUCT USE ISSUE",
        "INTENTIONAL PRODUCT MISUSE",
        "THERAPY INTERRUPTED",
        "THERAPY CESSATION",
        "TREATMENT NONCOMPLIANCE",
        "PRODUCT QUALITY ISSUE",
        "PRODUCT PACKAGING ISSUE",
        "MEDICATION ERROR",
        "ACCIDENTAL EXPOSURE TO PRODUCT",
        "EXPOSURE DURING PREGNANCY",
        "THERAPEUTIC PRODUCT EFFECT INCOMPLETE",
        "THERAPEUTIC PRODUCT EFFECT DECREASED",
        "THERAPEUTIC RESPONSE DECREASED",
        "THERAPEUTIC RESPONSE UNEXPECTED",
        "NO ADVERSE EVENT",
        "NO ADVERSE EFFECT",
        # added after profiling the top-120 terms of 4 quarters (2025q4-2026q3)
        "EXTRA DOSE ADMINISTERED",
        "PRODUCT DOSE OMISSION",
        "UNDERDOSE",
        "WRONG PRODUCT ADMINISTERED",
        "PRODUCT PRESCRIBING ERROR",
        "INCORRECT PRODUCT ADMINISTRATION DURATION",
        "PRODUCT ADMINISTERED TO PATIENT OF INAPPROPRIATE AGE",
        "DEVICE MALFUNCTION",
        "DEVICE BREAKAGE",
        "EXPOSURE VIA SKIN CONTACT",
        "MATERNAL EXPOSURE DURING PREGNANCY",
    }
)
