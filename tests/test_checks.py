import pytest

from drug_safety.spark import checks


def test_equal_counts():
    assert checks.check_equal_counts("x", 10, 10).passed
    assert not checks.check_equal_counts("x", 9, 10).passed


def test_min_count():
    assert checks.check_min_count("x", 300_000, 250_000).passed
    assert not checks.check_min_count("x", 100, 250_000).passed


def test_max_share():
    assert checks.check_max_share("corrupt", 1, 100_000, 0.0001).passed
    assert not checks.check_max_share("corrupt", 50, 100_000, 0.0001).passed
    assert checks.check_max_share("corrupt", 0, 0, 0.0001).passed


def test_unique(spark, silver):
    assert checks.check_unique(silver["reports"], "safetyreportid").passed
    dup = silver["reports"].unionByName(silver["reports"].limit(1))
    assert not checks.check_unique(dup, "safetyreportid").passed


def test_not_null(spark):
    ok = spark.createDataFrame([("1",), ("2",)], "safetyreportid string")
    bad = spark.createDataFrame([("1",), (None,)], "safetyreportid string")
    assert checks.check_not_null(ok, "safetyreportid").passed
    assert not checks.check_not_null(bad, "safetyreportid").passed


def test_no_orphans(spark, silver):
    assert checks.check_no_orphans(silver["drugs"], silver["reports"], "safetyreportid", "d").passed
    orphan = spark.createDataFrame([("9999",)], "safetyreportid string")
    assert not checks.check_no_orphans(orphan, silver["reports"], "safetyreportid", "d").passed


def test_allowed_values(spark):
    df = spark.createDataFrame([("suspect",), ("concomitant",)], "drug_role string")
    assert checks.check_allowed_values(df, "drug_role", {"suspect", "concomitant"}).passed
    bad = spark.createDataFrame([("suspect",), ("other",), (None,)], "drug_role string")
    result = checks.check_allowed_values(bad, "drug_role", {"suspect"})
    assert not result.passed and "'other'" in result.detail


def test_range(spark):
    ok = spark.createDataFrame([(1.5,), (None,), (120.0,)], "patient_age_years double")
    bad = spark.createDataFrame([(1.5,), (121.0,), (-1.0,)], "patient_age_years double")
    assert checks.check_range(ok, "patient_age_years", 0, 120).passed
    assert not checks.check_range(bad, "patient_age_years", 0, 120).passed


def test_share_with_child(silver):
    suspect = silver["drugs"].filter("drug_role = 'suspect'")
    # 19 of 20 fixture reports have a suspect drug (1005 is concomitant-only)
    passed = checks.check_share_with_child(silver["reports"], suspect, "safetyreportid", 0.9, "s")
    failed = checks.check_share_with_child(silver["reports"], suspect, "safetyreportid", 0.99, "s")
    assert passed.passed and "19 of 20" in passed.detail
    assert not failed.passed


def test_name_source_warns_but_never_fails(silver):
    result = checks.check_name_source(silver["drugs"], warn_above=0.0)
    assert not result.passed and result.severity == "warn"
    checks.enforce([result])  # a warning does not raise
    shares = checks.name_source_shares(silver["drugs"])
    assert set(shares) == {"openfda_generic_name", "active_substance", "medicinal_product"}


def test_enforce_raises_on_error():
    with pytest.raises(checks.DataCheckError, match="bad_one"):
        checks.enforce([checks.CheckResult("good", True, ""), checks.CheckResult("bad_one", False, "boom")])
