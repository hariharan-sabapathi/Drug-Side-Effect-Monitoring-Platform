from pyspark.sql import functions as F

from drug_safety.spark.transforms import normalize_name
from tests.conftest import rows_by_id


def test_corrupt_line_is_caught(raw):
    from drug_safety.spark.transforms import split_corrupt

    good, corrupt = split_corrupt(raw)
    assert corrupt.count() == 1
    assert good.count() == 23
    assert good.filter(F.col("safetyreportid").isNull()).count() == 0


def test_bronze_keeps_nested_shape_and_lineage(bronze):
    cols = bronze.columns
    for c in ("quarter", "safetyreportid", "patient", "primarysource", "source_file", "ingested_at"):
        assert c in cols
    assert "companynumb" not in cols  # fields outside the schema are dropped
    drug_fields = bronze.schema["patient"].dataType["drug"].dataType.elementType.fieldNames()
    assert "openfda" in drug_fields
    openfda_fields = (
        bronze.schema["patient"].dataType["drug"].dataType.elementType["openfda"].dataType.fieldNames()
    )
    assert "spl_id" not in openfda_fields and "package_ndc" not in openfda_fields
    assert bronze.filter(F.col("source_file").endswith("sample_reports.jsonl")).count() == 23


def test_latest_version_only(latest):
    rows = rows_by_id(latest)
    assert len(rows) == 20
    assert rows["1001"]["safetyreportversion"] == "2"
    # highest version wins even when a lower version has a later receipt date
    assert rows["1018"]["safetyreportversion"] == "3"


def test_reports_decoding(silver):
    r = rows_by_id(silver["reports"])
    assert r["1007"]["patient_age_years"] == 1.5  # 18 months
    assert r["1008"]["patient_age_years"] is None  # 999 years
    assert r["1013"]["patient_age_years"] == 50.0  # 5 decades
    assert r["1016"]["patient_age_years"] == 0.82  # 300 days
    assert r["1014"]["patient_age_years"] is None  # missing
    assert r["1009"]["patient_sex"] == "unknown"  # missing
    assert r["1014"]["patient_sex"] == "unknown"  # code 0
    assert r["1013"]["patient_sex"] == "male"
    assert r["1010"]["is_serious"] is False
    assert r["1011"]["is_death"] is True and r["1011"]["reporter_type"] == "lawyer"
    assert r["1011"]["country"] == "GB"  # falls back to primarysourcecountry
    assert r["1012"]["reporter_type"] == "unknown"
    assert r["1001"]["is_hospitalization"] is True
    assert r["1001"]["receive_date"].isoformat() == "2025-01-10"
    assert r["1004"]["drug_count"] == 3 and r["1020"]["reaction_count"] == 0


def test_drug_names_and_roles(silver):
    drugs = silver["drugs"].collect()
    by = {(d["safetyreportid"], d["drug_seq"]): d for d in drugs}
    assert by[("1002", 1)]["drug_name"] == "CETIRIZINE HYDROCHLORIDE"
    assert by[("1002", 1)]["drug_name_source"] == "active_substance"
    assert by[("1003", 1)]["drug_name"] == "HUMIRA PEN"
    assert by[("1003", 1)]["drug_name_source"] == "medicinal_product"
    assert by[("1019", 1)]["drug_name"] == "IBUPROFEN"
    assert by[("1001", 1)]["drug_name"] == "ADALIMUMAB"
    assert by[("1001", 1)]["drug_name_source"] == "openfda_generic_name"
    assert by[("1001", 1)]["manufacturer"] == "AbbVie Inc."
    assert by[("1012", 2)]["drug_role"] == "interacting"
    assert {d["drug_role"] for d in drugs if d["safetyreportid"] == "1005"} == {"concomitant"}


def test_drug_listed_twice_counts_once(silver):
    rows = silver["drugs"].filter("safetyreportid = '1004'").collect()
    names = sorted((r["drug_name"], r["drug_role"]) for r in rows)
    assert names == [("METFORMIN HYDROCHLORIDE", "suspect"), ("SEMAGLUTIDE", "concomitant")]
    kept = [r for r in rows if r["drug_name"] == "METFORMIN HYDROCHLORIDE"][0]
    assert kept["drug_seq"] == 1


def test_reactions(silver):
    rx = silver["reactions"]
    r1004 = rx.filter("safetyreportid = '1004'").collect()
    assert [r["reaction_term"] for r in r1004] == ["NAUSEA"]  # "Nausea" and "nausea " -> one
    r1006 = {r["reaction_term"]: r["is_side_effect"] for r in rx.filter("safetyreportid='1006'").collect()}
    assert r1006 == {"DRUG INEFFECTIVE": False, "OFF LABEL USE": False, "FATIGUE": True}
    assert rx.filter("safetyreportid = '1020'").count() == 0
    outcome = rx.filter("safetyreportid = '1011'").first()["reaction_outcome"]
    assert outcome == "fatal"
    # the older version of 1001 had only one reaction; the latest has two
    assert rx.filter("safetyreportid = '1001'").count() == 2


def test_normalize_name(spark):
    df = spark.createDataFrame([("  humira \t pen ",), ("",), (None,), ("Ozempic",)], ["n"])
    out = [r[0] for r in df.select(normalize_name(F.col("n"))).collect()]
    assert out == ["HUMIRA PEN", None, None, "OZEMPIC"]


def test_drug_name_aliases(spark):
    from drug_safety.spark.transforms import apply_aliases

    df = spark.createDataFrame([("ORAL SEMAGLUTIDE",), ("SEMAGLUTIDE",), ("ASPIRIN",), (None,)], ["n"])
    out = [r[0] for r in df.select(apply_aliases(F.col("n"))).collect()]
    assert out == ["SEMAGLUTIDE", "SEMAGLUTIDE", "ASPIRIN", None]


def test_no_python_udfs_in_plans(silver):
    for df in silver.values():
        plan = df._jdf.queryExecution().executedPlan().toString()
        assert "BatchEvalPython" not in plan and "ArrowEvalPython" not in plan
