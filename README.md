# Drug Side Effects Platform

![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?style=flat&logo=apachespark&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?style=flat&logo=apacheairflow&logoColor=white)
![AWS S3](https://img.shields.io/badge/AWS%20S3-569A31?style=flat&logo=amazons3&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=flat&logo=python&logoColor=white)
![Parquet](https://img.shields.io/badge/Parquet-50ABF1?style=flat&logo=apache&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat&logo=docker&logoColor=white)

------------------------------------------------------------------------

## Project Overview

> **Which drugs have the most serious side-effect reports, and what are
> the most common problems reported for each drug?**

This project is built for **drug-safety (pharmacovigilance) teams** who
watch their products, **pharmacists** asking "what is most often reported
with this drug?", and **researchers** looking for reactions that show up
unusually often with one drug.

When a patient has a bad reaction to a medicine, doctors, pharmacists,
patients and drug companies can report it to the FDA (FAERS, the FDA
Adverse Event Reporting System). openFDA publishes these reports as
nested JSON: 340,000-420,000 reports per quarter, about 3 GB zipped and
roughly 20 GB unzipped. Each report lists several drugs and several
reactions.

Airflow downloads one quarter at a time from openFDA into an **Amazon S3
data lake**, and **three PySpark jobs** turn the nested JSON into
**bronze, silver and gold Parquet layers**. **Spark SQL** answers the
question from the gold tables. A quarter is published only when every
data check passes, and an old quarter is reprocessed automatically when
FDA changes it.

## Key Findings

From the validated run on four quarters (**2025q4-2026q3**, 1,514,611
reports). Counts are reports where the drug is a suspect drug. Full
tables: [`docs/findings.md`](docs/findings.md).

-   **Most serious reports:** **RITUXIMAB** (18,392 of 19,110 reports,
    96.2% serious), then SEMAGLUTIDE (17,932) and RISANKIZUMAB-RZAA
    (16,809). Cancer and immune-system drugs lead the list: they treat
    severe illness, so serious outcomes are expected in their reports.
-   **Most reported drug:** **DUPILUMAB** (148,582 reports), but only
    **10.8%** are serious. Its most reported problem is itching
    (PRURITUS, 15.5% of its reports), then atopic dermatitis.
-   **Weight-loss (GLP-1) drugs are growing fast:** SEMAGLUTIDE went from
    **3,396 reports in 2025q4 to 10,778 in 2026q3** (3.2x), and
    ORFORGLIPRON appeared with 2,384 reports. NAUSEA is the most
    reported problem for both SEMAGLUTIDE and TIRZEPATIDE.
-   **Consumers now send most reports:** **46.4% to 55.4%** across the
    four quarters. Their reports are less often serious (36-46%) than
    doctors' (76-84%), which partly explains why the overall serious
    share fell from 55.8% to 52.2%.
-   **Reported far more often than expected:** **MENINGIOMA with
    MEDROXYPROGESTERONE ACETATE** (11,009 reports) is reported thousands
    of times more often with this drug than with all other drugs.

## Architecture

![Architecture](docs/architecture.png)

**Pipeline flow**

1.  **Data Sources** -- openFDA Drug Adverse Events: about 30 zipped
    JSON files per quarter, listed in FDA's download index.
2.  **Ingestion** -- Python reads the index, downloads the quarter's
    files and streams each one into gzipped JSON Lines (one report per
    line), never loading a whole file into memory.
3.  **Data Lake** -- The original zips and the JSON Lines land in
    Amazon S3 (`landing/`) and are never changed.
4.  **Data Processing** -- Three PySpark jobs build the layers: bronze
    (explicit nested schema), silver (latest version of each report;
    drugs and reactions flattened into their own tables; data checks)
    and gold (the answer tables).
5.  **Publish** -- After every check passes, one small manifest file
    per quarter points readers to the new data.
6.  **Analytics** -- Spark SQL on the gold tables produces the findings
    and charts.

**Orchestration** -- One Airflow DAG, running in Docker, checks FDA's
index every week and processes one quarter per run: a new quarter, a
quarter FDA has changed, or nothing. Each quarter is gigabytes of data
and several Spark jobs, so Airflow handles the schedule, retries a
failed step such as a download timeout, skips the run when nothing
changed, and keeps a history of every run.

See [`docs/architecture_detailed.png`](docs/architecture_detailed.png)
for the detailed diagram.

## Tech Stack

| Technology | Purpose |
|---|---|
| Python (requests, ijson, boto3) | Reads FDA's index, downloads the files, streams JSON to JSON Lines, uploads to S3 |
| Amazon S3 and IAM | The data lake (`landing/`, `bronze/`, `silver/`, `gold/`); least-privilege pipeline user |
| PySpark 3.5 | The three jobs: bronze, silver and gold (local mode, reads S3 with `s3a://`) |
| Spark SQL | Gold aggregations and the Key Findings queries |
| Parquet | Columnar files, partitioned by quarter |
| Apache Airflow | Schedules and orchestrates the pipeline |
| Docker Compose | Runs Airflow locally |
| GitHub Actions | CI: `ruff`, `pytest` (with Java and real local Spark) |

## Key Features

-   **Nested JSON with a fixed schema:** Every report, drug, reaction
    and FDA name field has an explicit schema, so each quarter loads the
    same way and Spark never has to scan 20 GB to guess types.
-   **JSON to JSON Lines:** FDA files are one huge JSON object each.
    Ingestion streams them into one report per line, so Spark can split
    the work across tasks.
-   **Flattening nested lists:** `explode()` turns each report's drug
    list and reaction list into rows, in their own silver tables.
-   **Safe publishing:** Each run writes to its own folder. Readers only
    follow the quarter's manifest, written last, so a failed run never
    changes the published data.
-   **Reprocesses when FDA changes data:** Each manifest stores a
    fingerprint of the quarter (files, reports, size). When FDA's index
    no longer matches, the next run reprocesses that quarter and logs
    the change.
-   **Data checks:** Counts must match through every layer, corrupt
    lines must stay under 0.01%, and at least 95% of reports must have a
    suspect drug. A failed check stops the run.
-   **Spark techniques:** window functions (latest report version, top
    reactions per drug), a broadcast join for the signal ratio
    ([query plan](docs/explain_reaction_signals.txt)) and no Python UDFs.
-   **Tests:** 57 pytest tests with real local Spark, covering
    transforms, checks, gold math, manifests, ingestion and the full
    publish, skip, rerun, change and failure paths.

## Data Layers

![Data model](docs/data_model.png)

`landing/` holds the original zips and the JSON Lines copies. **Bronze**
is one row per report with the nested structure kept, plus load
details. **Silver** has three tables: `reports` (one row per report,
latest version, decoded codes), `report_drugs` (one row per drug in a
report) and `report_reactions` (one row per reaction). **Gold** holds
the answer tables: `drug_safety_summary`, `drug_top_reactions`,
`reaction_signals`, `manufacturer_summary` and `quarterly_overview`.

One quarter (2026q3): 421,396 reports become 1,229,312 drug rows and
1,339,951 reaction rows in silver; about 71 MB of bronze Parquet and
23 MB of silver, from about 3 GB of zips.

## How the Numbers Are Defined

-   **Report:** one FAERS case (`safetyreportid`), counted once, in its
    latest version. A report belongs to the quarter in which FDA
    received that version (`receiptdate`), which is how openFDA files
    the downloads.
-   **Suspect drug:** the reporter marked this drug as the suspected
    cause (role 1). Concomitant (2), interacting (3) and
    not-administered (4) drugs are kept in silver but not counted in the
    rankings.
-   **Serious:** FDA's `serious = 1`: death, life-threatening,
    hospitalization, disability, birth defect or another serious
    outcome.
-   **Signal ratio (PRR):** how many times more often a reaction is
    reported with this drug than with all other drugs. A ratio of 4
    means the reaction makes up 4x more of this drug's reports than of
    everyone else's. Ranked by the low end of its 95% confidence
    interval, so tiny counts cannot look dramatic. Uses the last 4
    quarters.
-   **Not a side effect:** terms like DRUG INEFFECTIVE, OFF LABEL USE,
    PRODUCT DOSE OMISSION or WRONG PRODUCT ADMINISTERED describe how a
    drug was used, not a reaction to it. They are kept in silver
    (`is_side_effect = false`) but left out of side-effect rankings
    (11.2% of reaction rows in 2025q4).

## Data Issues Found and Fixed

Profiled on the full 2025q4 quarter (343,471 reports) before writing the
jobs:

| Issue | What was found | Fix |
|---|---|---|
| Report versions | 29.7% of reports are version 2 or later, but no report ID appears twice in a quarter | Keep the latest version per ID anyway; the checks count what was removed (0) |
| Receive vs receipt date | 19.0% of reports have a `receivedate` outside their quarter (all follow-ups) | Quarter by `receiptdate`, documented |
| Messy drug names | ACETAMINOPHEN appears in 28 spellings; 15.6% of drug rows have no FDA name match | Name = FDA generic name, then active substance, then product name; uppercased and trimmed; source kept in `drug_name_source` |
| Same drug, two names | ORAL SEMAGLUTIDE (3,058 rows) vs SEMAGLUTIDE (1,749) | Small alias table |
| Drugs listed twice | 112,574 reports list the same drug in the same role more than once (1,555,946 to 1,029,837 rows) | Remove duplicates per report, drug and role |
| Repeated reactions | 6,387 reports repeat a reaction term (1,130,139 to 1,118,982 rows) | Remove duplicates per report and term |
| Non-side-effect terms | 125,751 reaction rows (11.2%); 26,071 reports contain only such terms | `is_side_effect` flag |
| Age units | Ages in decades, years, months, weeks, days and hours; 60.7% of reports have an age; 1 age over 120 years | Convert to years; over 120 becomes NULL |
| Coded fields | Sex, reporter type, outcome and drug role are numeric codes, including an undocumented role 4 | Decoded with lookup maps; role 4 = "not administered" |

## Why PySpark: pandas vs PySpark

The same work in both: read the JSON Lines, keep the latest version of
each report, flatten the drug list, keep suspect drugs, clean names and
build `drug_safety_summary`. Median time, 4 CPUs, pandas limited to
12 GB of memory, Spark with a 6 GB driver
([full results](benchmarks/results.md)).

| Input | Reports | Size (.jsonl.gz) | pandas time | pandas memory | Spark time | Same result? |
|---|---|---|---|---|---|---|
| 1 file | 12,000 | 0.16 GB | 13.9 s | 3,733 MB | 13.2 s | yes, row by row |
| 5 files | 60,000 | 0.72 GB | 62.3 s | 10,537 MB | 20.3 s | yes, row by row |
| 1 quarter | 421,396 | 3.01 GB | out of memory | over 12 GB | 50.4 s | n/a |
| 4 quarters | 1,514,611 | 11.27 GB | out of memory | over 12 GB | 143.0 s | n/a |

On one file the two are even, because Spark has to start up first. From
5 files on, pandas is 3x slower and needs 10.5 GB of memory for 60,000
reports. A full quarter does not fit in 12 GB, while Spark finishes all
four quarters in under 2.5 minutes with the same 6 GB.

## Validation Results

The project was run end to end on four full quarters (2025q4-2026q3),
FDA export of 2026-12-14:

-   **Report counts match at every layer:** FDA index = landing = bronze
    = silver for every quarter (343,471 / 360,797 / 388,947 / 421,396);
    0 corrupt lines.
-   **Totals match FDA's API exactly:** 2025q4 and 2026q3, counted by
    receipt date (0.00% difference). By receive date the API is 7.6% and
    19.5% lower, because `receivedate` is the date of the first version
    and follow-ups land in later quarters.
-   **Top-10 reactions match FDA's API:** ADALIMUMAB 9 of 10 terms,
    SEMAGLUTIDE 8 of 10, METFORMIN HYDROCHLORIDE 6 of 10. The API counts
    every drug role, so a drug often taken alongside others (metformin)
    differs most ([details](docs/validation.md)).
-   **Rerun:** 2025q4 reprocessed with `force_reload`: gold tables
    identical row by row, manifest points to the new run.
-   **Skip:** scheduled run with every quarter published and unchanged:
    skipped at `check_published` in 2.7 s.
-   **Change:** 2026q1 fingerprint edited by hand: the next run picked it
    as changed, reprocessed it and logged it in `changes.jsonl`.
-   **Failure:** a silver check forced to fail: run stopped, manifest
    unchanged, old data still published.
-   **Run time (Airflow):** new quarter including download 549-581 s;
    reprocessing a quarter already in S3 201-270 s.
-   **All 57 tests pass** (also inside the Airflow image), and `ruff` is
    clean.

## Getting Started

Full instructions are in [`SETUP.md`](SETUP.md): create the S3 bucket and
IAM user (`aws/`), install Python 3.11, Java 17 and Docker, copy
`.env.example` to `.env`, then:

``` bash
docker compose up -d --build
```

Open <http://localhost:8080> and trigger the
`drug_events_quarterly_pipeline` DAG.
[`RUNBOOK.md`](RUNBOOK.md) explains how to rerun, backfill, and detect
and fix problems.

## Repository Structure

``` text
Drug-Side-Effects-Platform/
├── airflow/                       # Dockerfile and the DAG (drug_events_quarterly_pipeline)
├── src/drug_safety/ingest/        # FDA index, quarter choice, download, JSON to JSON Lines
├── src/drug_safety/spark/         # Bronze, silver and gold jobs, schemas, transforms, checks
├── src/drug_safety/storage/       # Data lake paths and manifests
├── sql/analysis.sql               # Spark SQL for the findings
├── benchmarks/                    # pandas vs PySpark benchmark and results
├── aws/                           # IAM policy
├── tests/                         # pytest and a small hand-made fixture
├── scripts/                       # Backfill, S3 jars, S3 connection check
├── docs/                          # Diagrams, charts, findings, validation
├── docker-compose.yaml
├── SETUP.md
└── RUNBOOK.md
```

## Limitations and Next Steps

-   **A report is not proof:** it means someone suspected the drug, not
    that the drug caused the problem.
-   **Most side effects are never reported:** reporting is voluntary.
-   **Popular drugs get more reports:** more people take them. That is
    why the project uses shares and ratios, not only counts.
-   **Bursts of reports:** news, lawsuits and company programs can cause
    sudden jumps (ETONOGESTREL: 379 to 10,151 reports per quarter).
-   **Some extreme ratios are not real signals:** a few small drugs get
    huge ratios from batches of about 50 reports that list the same
    drugs and one unusual term, and some FAERS "drugs" are devices
    (e.g. COPPER for a copper IUD). The findings show these separately.
-   **Duplicate cases:** the same case can be sent by two different
    senders; FAERS IDs do not catch that. Next step: cross-sender
    duplicate detection.
-   **Drug names depend on FDA's matching:** 2-3% of drug rows fall back
    to free-text product names.
-   **Spark runs in local mode:** the same jobs would run on AWS Glue,
    EMR or Databricks with configuration changes only.
-   **Next steps:** group reaction terms (MedDRA) and add a dashboard on
    the gold tables.

## Author

**Hariharan Nadanasabapathi**
