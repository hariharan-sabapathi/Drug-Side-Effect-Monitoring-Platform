-- Key Findings queries (Spark SQL). The ONE place for analysis SQL.
--
-- Run with:  python -m drug_safety.analysis
-- The runner registers these temp views from the PUBLISHED runs only
-- (manifests.published_path), across all published quarters:
--   drug_safety_summary, drug_top_reactions, manufacturer_summary,
--   quarterly_overview      (one row set per published quarter)
--   reaction_signals        (latest version: the last 4 published quarters)
-- Each query starts with "-- name: <id>" and "-- title: <text>".

-- name: q1_most_serious_drugs
-- title: Drugs with the most serious reports (>= 100 reports)
SELECT drug_name,
       SUM(reports)                                        AS reports,
       SUM(serious_reports)                                AS serious_reports,
       ROUND(SUM(serious_reports) / SUM(reports), 3)       AS serious_share,
       SUM(deaths)                                         AS deaths
FROM drug_safety_summary
GROUP BY drug_name
HAVING SUM(reports) >= 100
ORDER BY serious_reports DESC
LIMIT 15;

-- name: q2_top_reactions_top_drugs
-- title: Top 5 side effects reported for the 5 most-reported drugs (last 4 quarters)
WITH top_drugs AS (
    SELECT drug_name, SUM(reports) AS reports
    FROM drug_safety_summary
    GROUP BY drug_name
    ORDER BY reports DESC
    LIMIT 5
),
ranked AS (
    SELECT s.drug_name, s.reaction_term, s.reports, s.drug_reports,
           ROUND(s.reports / s.drug_reports, 3) AS share_of_drug_reports,
           ROW_NUMBER() OVER (PARTITION BY s.drug_name ORDER BY s.reports DESC, s.reaction_term) AS rn
    FROM reaction_signals s
    JOIN top_drugs t ON t.drug_name = s.drug_name
)
SELECT drug_name, rn AS rank, reaction_term, reports, drug_reports, share_of_drug_reports
FROM ranked
WHERE rn <= 5
ORDER BY drug_reports DESC, rn;

-- name: q3_strongest_signals
-- title: Reactions reported far more often than expected with one drug (>= 20 pair reports, drugs with >= 1,000 reports)
-- Ordered by the lower end of the 95% interval, so a ratio built on few reports does
-- not beat a slightly smaller ratio built on many. Drugs with fewer than 1,000 reports
-- are left out here: their top ratios are dominated by batches of near-identical
-- reports (e.g. one probiotic product + one rare term), see README "Data Issues".
SELECT drug_name, reaction_term, reports, drug_reports,
       ROUND(signal_ratio, 1)          AS signal_ratio,
       ROUND(signal_ratio_lower_95, 1) AS signal_ratio_lower_95,
       ROUND(share_with_drug, 3)       AS share_with_drug,
       ROUND(share_without_drug, 5)    AS share_without_drug
FROM reaction_signals
WHERE reports >= 20 AND drug_reports >= 1000 AND signal_ratio IS NOT NULL
ORDER BY signal_ratio_lower_95 DESC
LIMIT 15;

-- name: q3b_signals_small_drugs
-- title: The same ranking without the 1,000-report floor (shows the batch artifacts)
SELECT drug_name, reaction_term, reports, drug_reports, reaction_reports,
       ROUND(signal_ratio, 0) AS signal_ratio
FROM reaction_signals
WHERE reports >= 20 AND signal_ratio IS NOT NULL
ORDER BY signal_ratio_lower_95 DESC
LIMIT 10;

-- name: q4_who_reports
-- title: Who reports, and how serious their reports are
SELECT quarter, reports, serious_share,
       share_consumer, share_doctor, share_pharmacist,
       share_other_health_professional, share_lawyer, share_unknown,
       serious_share_consumer, serious_share_doctor, serious_share_pharmacist,
       serious_share_other_health_professional, serious_share_lawyer,
       share_us, share_non_us
FROM quarterly_overview
ORDER BY quarter;

-- name: q5_trend
-- title: Drugs whose report count grew most from the first to the last published quarter
WITH bounds AS (
    SELECT MIN(quarter) AS first_q, MAX(quarter) AS last_q FROM drug_safety_summary
),
pivot AS (
    SELECT d.drug_name,
           SUM(CASE WHEN d.quarter = b.first_q THEN d.reports ELSE 0 END) AS first_quarter_reports,
           SUM(CASE WHEN d.quarter = b.last_q  THEN d.reports ELSE 0 END) AS last_quarter_reports,
           MAX(b.first_q) AS first_q, MAX(b.last_q) AS last_q
    FROM drug_safety_summary d CROSS JOIN bounds b
    GROUP BY d.drug_name
)
SELECT drug_name, first_q, first_quarter_reports, last_q, last_quarter_reports,
       last_quarter_reports - first_quarter_reports AS growth,
       CASE WHEN first_quarter_reports = 0 THEN 'new'
            ELSE CAST(ROUND(last_quarter_reports / first_quarter_reports, 2) AS STRING)
       END AS growth_factor
FROM pivot
WHERE first_q <> last_q AND GREATEST(first_quarter_reports, last_quarter_reports) >= 100
ORDER BY growth DESC
LIMIT 15;

-- name: q6_manufacturers
-- title: Manufacturers with the most serious reports
SELECT manufacturer,
       SUM(reports)                                  AS reports,
       SUM(serious_reports)                          AS serious_reports,
       ROUND(SUM(serious_reports) / SUM(reports), 3) AS serious_share,
       MAX_BY(top_drug, top_drug_reports)            AS top_drug
FROM manufacturer_summary
GROUP BY manufacturer
ORDER BY serious_reports DESC
LIMIT 15;
