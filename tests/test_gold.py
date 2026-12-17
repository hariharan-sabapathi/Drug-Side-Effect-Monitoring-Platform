import math

import pytest

from drug_safety.spark import gold


# --------------------------------------------------------------- tiny data
@pytest.fixture(scope="module")
def tiny(spark):
    """10 reports with a suspect drug (A in 1-4, B in 5-10) plus one report with
    only a concomitant drug, and an older copy of report 3 in an earlier quarter."""
    reports = spark.createDataFrame(
        [("2025q2", str(i), True, False, False) for i in range(1, 12)]
        + [("2025q1", "3", True, False, False)],
        "quarter string, safetyreportid string, is_serious boolean, is_death boolean, "
        "is_hospitalization boolean",
    )
    drug_rows = [("2025q2", str(i), "A", "suspect", "M1") for i in range(1, 5)]
    drug_rows += [("2025q2", str(i), "B", "suspect", "M2") for i in range(5, 11)]
    drug_rows += [("2025q2", "11", "C", "concomitant", "M3"), ("2025q1", "3", "A", "suspect", "M1")]
    drugs = spark.createDataFrame(
        drug_rows,
        "quarter string, safetyreportid string, drug_name string, drug_role string, manufacturer string",
    )
    rx_rows = [("2025q2", i, "X", True) for i in ("1", "2", "3", "5", "11")]
    rx_rows += [("2025q2", i, "Y", True) for i in ("4", "6")]
    rx_rows += [("2025q2", "1", "DRUG INEFFECTIVE", False), ("2025q1", "3", "Z", True)]
    reactions = spark.createDataFrame(
        rx_rows, "quarter string, safetyreportid string, reaction_term string, is_side_effect boolean"
    )
    return reports, drugs, reactions


def test_signal_ratio_hand_computed(tiny):
    out = {
        (r["drug_name"], r["reaction_term"]): r for r in gold.reaction_signals(*tiny, min_reports=1).collect()
    }
    ax = out[("A", "X")]
    # a=3 (A & X), A has 4 reports, X has 4 reports, 10 reports in the universe
    # ratio = (3/4) / ((4-3)/(10-4)) = 0.75 / 0.1667 = 4.5
    assert ax["reports"] == 3 and ax["drug_reports"] == 4 and ax["reaction_reports"] == 4
    assert ax["total_reports"] == 10  # report 11 (concomitant only) is not in the universe
    assert ax["signal_ratio"] == pytest.approx(4.5)
    se = math.sqrt(1 / 3 - 1 / 4 + 1 / 1 - 1 / 6)
    assert ax["signal_ratio_lower_95"] == pytest.approx(math.exp(math.log(4.5) - 1.96 * se), abs=1e-3)
    # B & X: (1/6) / (3/4) = 0.222
    assert out[("B", "X")]["signal_ratio"] == pytest.approx(0.222, abs=1e-3)
    # the older copy of report 3 (quarter 2025q1) is ignored; DRUG INEFFECTIVE is not a side effect
    assert ("A", "Z") not in out
    assert all(k[1] != "DRUG INEFFECTIVE" for k in out)


def test_signal_min_reports_filter(tiny):
    rows = gold.reaction_signals(*tiny, min_reports=2).collect()
    assert {(r["drug_name"], r["reaction_term"]) for r in rows} == {("A", "X")}


def test_signal_ratio_null_when_reaction_only_with_drug(spark, tiny):
    reports, drugs, reactions = tiny
    only_a = reactions.filter("reaction_term = 'Y' AND safetyreportid = '4'")
    rows = gold.reaction_signals(reports, drugs, only_a, min_reports=1).collect()
    assert rows[0]["signal_ratio"] is None  # no reports without the drug -> undefined


def test_broadcast_join_in_signal_plan(tiny):
    df = gold.reaction_signals(*tiny, min_reports=1)
    plan = df._jdf.queryExecution().executedPlan().toString()
    assert "BroadcastHashJoin" in plan or "BroadcastExchange" in plan


# ----------------------------------------------------------- fixture data
def test_drug_safety_summary(silver):
    out = {
        r["drug_name"]: r
        for r in gold.drug_safety_summary(silver["reports"], silver["drugs"], min_reports=6).collect()
    }
    ada = out["ADALIMUMAB"]
    assert (ada["reports"], ada["serious_reports"], ada["deaths"], ada["hospitalizations"]) == (6, 6, 1, 1)
    assert ada["serious_share"] == 1.0
    met = out["METFORMIN HYDROCHLORIDE"]
    # listed twice in report 1004 but counted once; 1010 and 1016 are not serious
    assert met["reports"] == 6 and met["serious_reports"] == 4 and met["serious_share"] == 0.6667
    assert met["rank_by_reports"] == 1  # three drugs tie at 6 reports
    assert out["HUMIRA PEN"]["rank_by_reports"] is None  # below the 6-report threshold
    assert met["rank_by_serious_reports"] == 3


def test_drug_top_reactions(silver):
    rows = (
        gold.drug_top_reactions(
            silver["reports"], silver["drugs"], silver["reactions"], min_reports=1, top_n=3
        )
        .filter("drug_name = 'ADALIMUMAB'")
        .orderBy("rank_in_drug")
        .collect()
    )
    assert len(rows) == 3
    assert rows[0]["reaction_term"] == "FATIGUE" and rows[0]["reports"] == 2
    assert rows[0]["share_of_drug_reports"] == pytest.approx(2 / 6, abs=1e-4)
    terms = {r["reaction_term"] for r in rows}
    assert "DRUG INEFFECTIVE" not in terms and "OFF LABEL USE" not in terms


def test_top_reactions_respect_min_reports(silver):
    df = gold.drug_top_reactions(silver["reports"], silver["drugs"], silver["reactions"], min_reports=100)
    assert df.count() == 0


def test_manufacturer_summary(silver):
    out = {
        r["manufacturer"]: r for r in gold.manufacturer_summary(silver["reports"], silver["drugs"]).collect()
    }
    abbvie = out["AbbVie Inc."]
    assert abbvie["reports"] == 6 and abbvie["top_drug"] == "ADALIMUMAB" and abbvie["drugs"] == 1
    assert abbvie["deaths"] == 1


def test_quarterly_overview(silver):
    rows = gold.quarterly_overview(silver["reports"], silver["drugs"]).collect()
    assert len(rows) == 1
    o = rows[0]
    assert o["reports"] == 20 and o["serious_reports"] == 18 and o["serious_share"] == 0.9
    assert o["reports_with_suspect_drug"] == 19
    assert o["share_us"] == 0.85 and o["share_non_us"] == 0.15
    assert o["share_consumer"] == 0.15 and o["share_lawyer"] == 0.05 and o["share_unknown"] == 0.05
    assert o["deaths"] == 1
