# Drug Side Effects Platform

![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![AWS S3](https://img.shields.io/badge/AWS-S3-569A31?logo=amazons3&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-2.11-017CEE?logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Parquet](https://img.shields.io/badge/Apache-Parquet-50ABF1?logo=apache&logoColor=white)

## Project Overview

> **Which drugs have the most serious side-effect reports, and what are the most common problems reported for each drug?**

When a patient has a bad reaction to a medicine, doctors, pharmacists, patients and drug companies can report it to the
FDA (FAERS, the FDA Adverse Event Reporting System). openFDA publishes these reports as nested JSON: 340,000–420,000
reports per quarter, about 3 GB zipped and roughly 20 GB unzipped. Each report lists several drugs and several reactions.

This project downloads one quarter at a time from openFDA, lands the files in an **S3 data lake**, and runs **three
PySpark jobs** that turn the nested JSON into **bronze → silver → gold Parquet layers**. **Spark SQL** answers the
question from the gold tables. **Airflow** in Docker runs one quarter per run, publishes it only when every data check
passes, and reprocesses an old quarter automatically when FDA changes it.

**Who it is for:** drug-safety (pharmacovigilance) teams watching their products, pharmacists asking "what is most
often reported with this drug?", and researchers looking for reactions that show up unusually often with one drug.

## Key Findings

Four quarters (2025q4–2026q3), 1,514,611 reports. Full tables: [`docs/findings.md`](docs/findings.md).

- **RITUXIMAB has the most serious reports** (18,392 of 19,110 reports, 96.2% serious), followed by SEMAGLUTIDE
  (17,932) and RISANKIZUMAB-RZAA (16,809). Oncology and immunology drugs dominate: they treat severe illness, so
  serious outcomes are expected in their reports.
- **DUPILUMAB is the most reported drug** (148,582 reports) but only 10.8% of its reports are serious. Its top
  reported problems are itching (PRURITUS, 15.5% of its reports) and atopic dermatitis.
- **GLP-1 drugs are growing fast.** SEMAGLUTIDE went from 3,396 reports in 2025q4 to 10,778 in 2026q3 (×3.2), and
  ORFORGLIPRON appeared with 2,384 reports. NAUSEA is the most reported problem for both SEMAGLUTIDE and TIRZEPATIDE.
- **Consumers now send most reports** (46.4% → 55.4% across the four quarters), and their reports are less often
  serious (36–46%) than doctors' (76–84%). The overall serious share drops from 55.8% to 52.2% as a result.
- **Some reactions are reported thousands of times more often than expected with one drug**, e.g. MENINGIOMA with
  MEDROXYPROGESTERONE ACETATE (11,009 reports, signal ratio lower bound 4,429). Many extreme ratios on small drugs are
  batch artifacts (about 50 reports that each list the same long drug list and one unusual term); the
  analysis shows them separately.

| Most serious reports | Who reports |
|---|---|
| ![Most serious drugs](docs/charts/most_serious_drugs.png) | ![Who reports](docs/charts/who_reports.png) |

More charts: [serious share](docs/charts/serious_share.png), [signals](docs/charts/strongest_signals.png),
[trend](docs/charts/trend.png).

## Architecture

![Architecture](docs/architecture.png)

1. **Find work:** read FDA's download index; pick a quarter (requested, new, or changed since it was published).
2. **Ingest (Python):** download the quarter's zip files in parallel and stream each JSON array to gzipped JSON Lines
   in `landing/` (S3), never loading a file into memory.
3. **Bronze (PySpark):** read with an explicit nested schema, keep corrupt lines aside, add load metadata.
4. **Silver (PySpark):** keep the latest version of each report and flatten drugs and reactions with `explode()`.
5. **Gold (PySpark):** summaries, top reactions, signal ratios, manufacturers, quarterly overview.
6. **Publish:** run all data checks, then write the quarter's manifest, the single pointer readers follow.

Detailed diagram: [`docs/architecture_detailed.png`](docs/architecture_detailed.png).

## Tech Stack

| Layer | Tool |
|---|---|
| Processing | PySpark 3.5 (DataFrame API + Spark SQL), local mode |
| Storage | AWS S3 (`s3a://`) with Parquet, partitioned by quarter; or a local folder for development |
| Ingestion | Python: `requests`, `ijson` (streaming JSON), `boto3` |
| Orchestration | Apache Airflow 2.11 (LocalExecutor) in Docker Compose, Postgres metadata DB |
| Analysis | Spark SQL (`sql/analysis.sql`), pandas + matplotlib for charts |
| Quality | pytest (57 tests, real local Spark), ruff, GitHub Actions CI |

## Key Features

- **Nested JSON schema:** an explicit `StructType` for reports, drugs, reactions and `openfda` fields; no schema inference over 20 GB.
- **JSON → JSON Lines:** FDA files are one huge JSON array; `ijson` streams them to line-per-report `.jsonl.gz` so Spark can split the work.
- **`explode()` flattening:** `posexplode` turns each report's drug list and reaction list into rows, keeping their order.
- **Partitioned Parquet:** every table is partitioned by `quarter` and written to its own `run_id` folder.
- **Safe publish with manifests:** readers only follow `_manifests/drug_events/<quarter>.json`, written last; a failed run never changes what is published.
- **Data checks:** counts must match through every layer, corrupt lines stay under 0.01%, and ≥ 95% of reports must have a suspect drug; failures stop the run.
- **Window rankings:** `row_number()` keeps the latest report version and ranks top reactions per drug.
- **Broadcast join:** small per-drug and per-reaction totals are broadcast for the signal ratio ([plan](docs/explain_reaction_signals.txt)).
- **Backfill:** `scripts/backfill.sh` triggers the DAG once per quarter; the DAG processes one quarter per run.
- **Automatic reprocessing:** each manifest stores the source fingerprint (files, records, size); when FDA changes it, the next scheduled run reprocesses that quarter and logs the change in `changes.jsonl`.
- **Tests:** transforms, checks, gold math (hand-computed PRR), quarter logic, manifests, ingestion with a fake FDA, end-to-end publish/skip/rerun/change/failure, and the DAG structure.

## Data Layers

![Data model](docs/data_model.png)

`landing/` holds the original zips and the JSON Lines copies. **Bronze** is one row per report with the nested
structure intact plus load metadata. **Silver** has three tables: `reports` (one row per report, latest version,
decoded codes), `report_drugs` (one row per report × drug × role) and `report_reactions` (one row per report ×
reaction term). **Gold** holds the answer tables: `drug_safety_summary`, `drug_top_reactions`, `reaction_signals`,
`manufacturer_summary` and `quarterly_overview`.

Per quarter (2026q3): 421,396 reports → 1,229,312 drug rows and 1,339,951 reaction rows in silver. One quarter is
about 71 MB of bronze Parquet and 23 MB of silver, from roughly 3 GB of zips.

## How the Numbers Are Defined

- **A report** is one FAERS case (`safetyreportid`), counted once in its latest version. Quarter = the quarter in
  which FDA received that version (`receiptdate`), which is how openFDA files the downloads.
- **Suspect drug:** the reporter marked this drug as the suspect (role 1). Interacting (2), concomitant (3) and
  not-administered (4) drugs are kept in silver but not counted in the rankings.
- **Serious:** FDA's `serious = 1`: death, life-threatening, hospitalization, disability, birth defect or another
  serious outcome.
- **Signal ratio (PRR):** how many times more often a reaction is reported with this drug than with all other drugs.
  A ratio of 4 means "this reaction makes up 4× more of this drug's reports than of everyone else's". Ranked by the
  lower end of its 95% confidence interval, so tiny counts cannot look dramatic. Computed over the last 4 quarters.
- **Why "DRUG INEFFECTIVE" is not a side effect:** terms like DRUG INEFFECTIVE, OFF LABEL USE, PRODUCT DOSE OMISSION
  or WRONG PRODUCT ADMINISTERED describe how the drug was used or that it did not work, not a reaction to it. They
  are kept in silver (`is_side_effect = false`) but left out of side-effect rankings. They were 11.2% of reaction rows
  in 2025q4.

## Data Issues Found and Fixed

Profiled on the full 2025q4 quarter (343,471 reports) before writing the jobs:

| Issue | What was found | Fix |
|---|---|---|
| Report versions | 29.7% of reports are version ≥ 2, yet no report id appears twice in a quarter | Keep the latest version per id anyway (window); checks count what was removed (0) |
| Receive vs receipt date | 19.0% of reports have a `receivedate` outside their quarter (all follow-ups) | Quarter by `receiptdate`, documented |
| Messy drug names | ACETAMINOPHEN appears in 28 spellings; 15.6% of drug rows have no `openfda` match | Name = openfda generic → active substance → product name, uppercased and trimmed; source kept in `drug_name_source` |
| Same drug, two names | ORAL SEMAGLUTIDE (3,058 rows) vs SEMAGLUTIDE (1,749) | Small alias table |
| Drugs listed twice | 112,574 reports list the same drug in the same role more than once (1,555,946 → 1,029,837 rows) | Deduplicate per report × drug × role |
| Repeated reactions | 6,387 reports repeat a reaction term (1,130,139 → 1,118,982 rows) | Deduplicate per report × term |
| Non-side-effect terms | 125,751 reaction rows (11.2%); 26,071 reports contain only such terms | `is_side_effect` flag |
| Age units | Ages in decades, years, months, weeks, days and hours; 60.7% of reports have an age; 1 age > 120 years | Convert to years; > 120 → NULL |
| Coded fields | Sex, reporter type, outcome and drug role are numeric codes (incl. an undocumented role 4) | Decoded with lookup maps; role 4 = "not administered" |

## pandas vs PySpark

Same work in both engines: read the JSON Lines, keep the latest version of each report, flatten the drug list, keep
suspect drugs, normalize names and compute `drug_safety_summary`. Median wall time, each run in a fresh process; 4 CPUs,
pandas capped at 12 GB of memory, Spark `local[*]` with a 6 GB driver ([full results](benchmarks/results.md)).

| Input | Reports | Size (.jsonl.gz) | pandas time | pandas peak RAM | Spark time | Same result? |
|---|---|---|---|---|---|---|
| 1 file | 12,000 | 0.16 GB | 13.9 s | 3,733 MB | 13.2 s | yes, row by row |
| 5 files | 60,000 | 0.72 GB | 62.3 s | 10,537 MB | 20.3 s | yes, row by row |
| 1 quarter | 421,396 | 3.01 GB | out of memory | > 12 GB | 50.4 s | n/a |
| 4 quarters | 1,514,611 | 11.27 GB | out of memory | > 12 GB | 143.0 s | n/a |

On one file the two are even, because Spark pays for starting the JVM. From 5 files on, pandas is 3× slower and needs
about 10.5 GB of RAM for 60,000 reports; a full quarter does not fit in 12 GB, while Spark finishes all four quarters in
under 2.5 minutes with a fixed 6 GB heap.

## Validation Results

| Check | Result |
|---|---|
| Reports per quarter, index = landing = bronze = silver | 343,471 / 360,797 / 388,947 / 421,396, all equal at every layer; 0 corrupt lines |
| Totals vs openFDA API (by receipt date) | 2025q4 and 2026q3 match exactly (0.00% difference) |
| Top-10 reactions vs API | ADALIMUMAB 9/10, SEMAGLUTIDE 8/10, METFORMIN HYDROCHLORIDE 6/10 terms shared ([details](docs/validation.md)) |
| **Rerun test** | 2025q4 reprocessed with `force_reload`: gold tables identical row by row, manifest points to the new run |
| **Skip test** | Scheduled run with all quarters published and unchanged: skipped at `check_published` in 2.7 s |
| **Change test** | 2026q1 fingerprint edited (`records` − 1): next run picked it as `changed`, reprocessed it, wrote `changes.jsonl` |
| **Failure test** | Silver check forced to fail: run stopped with `DataCheckError`, manifest unchanged, old run still published |
| Backfill (Airflow) | New quarter incl. download: 549–581 s; reprocess of a landed quarter: 201–270 s |
| Tests and lint | 57 tests pass (also inside the Airflow image), `ruff` clean |

The API's totals by `receivedate` are 7.6% (2025q4) and 19.5% (2026q3) lower than ours because `receivedate` is the
date of the first version; follow-ups land in later quarters. Top-10 differences come from scope: the API counts a
reaction for any drug role and cannot exclude concomitant drugs, so METFORMIN (often a concomitant drug) differs most.

## Getting Started

You need Python 3.11, Java 17 and Docker. Step-by-step setup for AWS S3, VS Code and Airflow is in
[`SETUP.md`](SETUP.md); daily operations and troubleshooting are in [`RUNBOOK.md`](RUNBOOK.md).

```bash
python3.11 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
pytest
```

```bash
cp .env.example .env   # then fill in your bucket and keys
docker compose build && docker compose up -d   # Airflow UI on http://localhost:8080
```

## Repository Structure

```
airflow/          Dockerfile and the DAG (drug_events_quarterly_pipeline)
src/drug_safety/  ingest/, spark/ (bronze, silver, gold jobs), storage/ (lake + manifests), pipeline, analysis, validate
sql/              Spark SQL for the findings
tests/            pytest suite and a small hand-made fixture
benchmarks/       pandas vs PySpark benchmark and its results
scripts/          backfill, S3 jars, S3 connection check
aws/              least-privilege IAM policy (placeholders)
docs/             diagrams, charts, findings, validation, Spark plan
```

## Limitations and Next Steps

- **A report does not prove the drug caused the problem.** It means someone suspected it.
- Reporting is voluntary, so most side effects are never reported.
- Popular drugs get more reports just because more people take them. That is why the project uses shares and ratios,
  not only counts.
- News, lawsuits and company programs can cause bursts of reports (e.g. ETONOGESTREL: 379 → 10,151 reports per quarter).
- The same case can be reported twice by different senders; FAERS ids do not catch that.
- Drug names depend on FDA's `openfda` matching; 2–3% of drug rows fall back to free-text product names.
- Spark runs in local mode. The same jobs would run on AWS Glue, EMR or Databricks with configuration changes only.
- Next steps: MedDRA grouping of reaction terms, cross-sender duplicate detection, and a dashboard on the gold tables.

## Disclaimer

*For portfolio and educational use. Not medical advice.*

## Author

**&lt;YOUR NAME&gt;** · [LinkedIn](https://www.linkedin.com/in/<YOUR_LINKEDIN>) · [GitHub](https://github.com/<YOUR_GITHUB>)
