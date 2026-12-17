"""Data checks. A failed check raises DataCheckError: the job stops and nothing
is published (the previous good run stays live)."""

from __future__ import annotations

import logging
from dataclasses import asdict, dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

log = logging.getLogger(__name__)


class DataCheckError(RuntimeError):
    pass


@dataclass
class CheckResult:
    name: str
    passed: bool
    detail: str
    severity: str = "error"  # "error" fails the job, "warn" is only logged

    def as_dict(self) -> dict:
        return asdict(self)


def enforce(results: list[CheckResult]) -> list[dict]:
    """Log every result; raise if any error-level check failed."""
    for r in results:
        level = logging.INFO if r.passed else (logging.WARNING if r.severity == "warn" else logging.ERROR)
        log.log(level, "check %-32s %s  %s", r.name, "PASS" if r.passed else "FAIL", r.detail)
    failed = [r for r in results if not r.passed and r.severity == "error"]
    if failed:
        raise DataCheckError("data checks failed: " + "; ".join(f"{r.name}: {r.detail}" for r in failed))
    return [r.as_dict() for r in results]


# ------------------------------------------------------------------ counts
def check_equal_counts(name: str, actual: int, expected: int) -> CheckResult:
    return CheckResult(name, actual == expected, f"actual={actual:,} expected={expected:,}")


def check_min_count(name: str, actual: int, minimum: int) -> CheckResult:
    return CheckResult(name, actual >= minimum, f"actual={actual:,} minimum={minimum:,}")


def check_max_share(name: str, part: int, total: int, max_share: float) -> CheckResult:
    share = part / total if total else 0.0
    return CheckResult(name, share <= max_share, f"{part:,} of {total:,} = {share:.5%} (max {max_share:.3%})")


# ------------------------------------------------------------- dataframes
def check_not_null(df: DataFrame, column: str) -> CheckResult:
    nulls = df.filter(F.col(column).isNull()).count()
    return CheckResult(f"{column}_not_null", nulls == 0, f"{nulls:,} NULL values")


def check_unique(df: DataFrame, key: str) -> CheckResult:
    dupes = df.groupBy(key).count().filter("count > 1").count()
    return CheckResult(f"{key}_unique", dupes == 0, f"{dupes:,} duplicated keys")


def check_no_orphans(child: DataFrame, parent: DataFrame, key: str, child_name: str) -> CheckResult:
    orphans = child.join(parent.select(key), key, "left_anti").count()
    return CheckResult(f"{child_name}_has_parent", orphans == 0, f"{orphans:,} rows without a report")


def check_allowed_values(df: DataFrame, column: str, allowed: set[str]) -> CheckResult:
    bad = (
        df.filter(F.col(column).isNull() | ~F.col(column).isin(sorted(allowed)))
        .groupBy(column)
        .count()
        .collect()
    )
    detail = ", ".join(f"{r[column]!r}={r['count']}" for r in bad) or "all values allowed"
    return CheckResult(f"{column}_allowed_values", not bad, detail)


def check_range(df: DataFrame, column: str, low: float, high: float) -> CheckResult:
    bad = df.filter(F.col(column).isNotNull() & ((F.col(column) < low) | (F.col(column) > high))).count()
    return CheckResult(f"{column}_in_{low:g}_{high:g}", bad == 0, f"{bad:,} values out of range")


def check_share_with_child(
    reports: DataFrame, child: DataFrame, key: str, min_share: float, name: str
) -> CheckResult:
    total = reports.count()
    with_child = reports.join(child.select(key).distinct(), key, "left_semi").count()
    share = with_child / total if total else 0.0
    return CheckResult(
        name, share >= min_share, f"{with_child:,} of {total:,} = {share:.2%} (min {min_share:.0%})"
    )


def name_source_shares(drugs: DataFrame) -> dict[str, float]:
    total = drugs.count()
    rows = drugs.groupBy("drug_name_source").count().collect()
    return {r["drug_name_source"]: round(r["count"] / total, 4) for r in rows} if total else {}


def check_name_source(drugs: DataFrame, warn_above: float = 0.05) -> CheckResult:
    """Warn (don't fail) on the share of names taken from the messy free text."""
    shares = name_source_shares(drugs)
    free_text = shares.get("medicinal_product", 0.0)
    return CheckResult(
        "drug_name_from_free_text",
        free_text <= warn_above,
        f"{free_text:.2%} of drug rows named from medicinalproduct; all sources: {shares}",
        severity="warn",
    )
