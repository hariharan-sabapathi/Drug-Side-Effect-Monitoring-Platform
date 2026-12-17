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

This project is built for **drug-safety teams** who watch their
company's drugs, **pharmacists** who want to know what is most often
reported with a drug, and **researchers** looking for side effects that
show up unusually often with one drug.

When a patient has a bad reaction to a medicine, doctors, pharmacists,
patients and drug companies can report it to the FDA. The FDA publishes
these reports on openFDA: about 400,000 reports every quarter, roughly
20 GB of JSON. Each report lists the drugs the patient took and the
problems they had.

Airflow downloads one quarter at a time into **Amazon S3**, and **three
PySpark jobs** turn the raw JSON into clean **bronze, silver and gold
tables**. **Spark SQL** answers the question from the gold tables. A
quarter is published only if every data check passes.

## Key Findings

From four quarters of data (**2025q4-2026q3**, 1.5 million reports).
Full tables: [`docs/findings.md`](docs/findings.md).

-   **Most serious reports:** **RITUXIMAB**, a cancer and immune drug:
    96% of its 19,110 reports are serious. Drugs for severe illnesses
    lead this list, which is expected.
-   **Most reported drug:** **DUPILUMAB**, an eczema drug (148,582
    reports), but only 11% are serious. Its most reported problem is
    itching.
-   **Weight-loss drugs are growing fast:** reports for **SEMAGLUTIDE**
    tripled in nine months (3,396 to 10,778 per quarter). Nausea is the most
    reported problem for both SEMAGLUTIDE and TIRZEPATIDE.
-   **Patients now send most reports:** up from **46% to 55%**. Their
    reports are less often serious than doctors' reports.
-   **Unusual pattern:** **MENINGIOMA** (a brain tumor) is reported
    thousands of times more often with **MEDROXYPROGESTERONE ACETATE**
    (a birth-control injection) than with all other drugs.

## Architecture

![Architecture](docs/architecture.png)

**Pipeline flow**

1.  **Data Sources** -- openFDA drug side-effect reports: about 30 zipped
    JSON files per quarter.
2.  **Ingestion** -- Python downloads the files and converts each one to
    JSON Lines (one report per line), so Spark can read them in
    parallel.
3.  **Data Lake** -- The downloaded files are stored in Amazon S3 and
    never changed.
4.  **Data Processing** -- Three PySpark jobs build bronze (raw
    reports), silver (cleaned and checked) and gold (the answer tables).
5.  **Publish** -- Only after every check passes, a small file marks the
    quarter as ready to use.
6.  **Analytics** -- Spark SQL on the gold tables produces the findings.

**Orchestration** -- One Airflow DAG, running in Docker, checks FDA's
index every week and processes one quarter per run: a new quarter, a
quarter FDA has changed, or nothing.

See [`docs/architecture_detailed.png`](docs/architecture_detailed.png)
for the detailed diagram.

## Tech Stack

| Technology | Purpose |
|---|---|
| Python | Downloads the FDA files and converts them to JSON Lines |
| Amazon S3 | Stores every layer of data |
| PySpark | Cleans the data and builds the bronze, silver and gold tables |
| Spark SQL | Builds the answer tables and the findings |
| Parquet | File format for every table, split by quarter |
| Apache Airflow | Schedules and runs the pipeline |
| Docker Compose | Runs Airflow locally |
| GitHub Actions | Runs the tests on every push |

## Key Features

-   **Handles nested JSON:** each report holds lists of drugs and
    reactions. Spark splits these lists into their own tables.
-   **Fixed schema:** the data structure is defined in code, so every
    quarter loads the same way.
-   **Safe publishing:** a failed run never changes the data already
    published.
-   **Detects FDA updates:** FDA sometimes changes old quarters. The
    pipeline notices and reprocesses that quarter automatically.
-   **Data checks:** report counts must match at every step. If a check
    fails, the run stops.
-   **Tests:** 57 tests, including what happens when a run fails, is
    repeated or is skipped.

## Data Layers

![Data model](docs/data_model.png)

-   **Landing:** the files exactly as downloaded from FDA.
-   **Bronze:** one row per report, still in FDA's nested format.
-   **Silver:** the reports cleaned and split into three tables:
    reports, the drugs in each report, and the reactions in each report.
-   **Gold:** the answer tables, such as each drug's serious reports and
    its top reactions.

One quarter of about 3 GB of zips becomes 71 MB in bronze and 23 MB in
silver.

## How the Numbers Are Defined

-   **Report:** one patient's problem sent to the FDA. If the report is
    updated later, only the newest update is counted.
-   **Suspect drug:** a report can list many drugs the patient was
    taking. Only the drug the reporter blames is counted.
-   **Serious:** the patient died, nearly died, went to hospital, was
    disabled or had a baby with a birth defect.
-   **Signal ratio:** compares one drug with all other drugs. Example:
    if 10% of a drug's reports mention headache, but only 2% of all
    other reports do, the ratio is 5 (headache is reported 5x more often
    with that drug).
-   **Not a side effect:** some reports say "the drug didn't work" or
    "used for the wrong illness". These are not side effects, so they
    are left out of the side-effect rankings.

## Data Issues Found and Fixed

Found by checking one full quarter (343,471 reports) before building the
pipeline:

| Issue | What was found | Fix |
|---|---|---|
| Messy drug names | ACETAMINOPHEN was spelled 28 different ways | Use FDA's cleaned name when available |
| Same drug, two names | "ORAL SEMAGLUTIDE" and "SEMAGLUTIDE" | Merged into one name |
| Drugs listed twice | 112,574 reports list the same drug more than once | Duplicates removed |
| Reactions listed twice | 6,387 reports repeat the same reaction | Duplicates removed |
| Not side effects | 11% of reactions were things like "drug didn't work" | Flagged and left out of side-effect rankings |
| Mixed age units | Ages in years, months, weeks, days and hours | All converted to years |
| Coded values | Sex, reporter type and outcome stored as numbers | Turned into readable labels |
| Updated reports | 30% of reports are updates of an earlier report | Only the newest update is kept |

## Why PySpark

The same work was run in pandas and PySpark on the same machine
([full results](benchmarks/results.md)):

| Input | pandas | PySpark |
|---|---|---|
| 1 file (12,000 reports) | 13.9 s | 13.2 s |
| 1 quarter (421,396 reports) | out of memory | 50.4 s |
| 4 quarters (1.5 million reports) | out of memory | 143.0 s |

On small inputs pandas is just as fast, but a full quarter does not fit
in memory. Spark processes all four quarters in under 2.5 minutes.

## Validation Results

The pipeline was run end to end on four full quarters:

-   **No reports lost:** the report count is the same at every step,
    from FDA's file list to the silver tables.
-   **Matches FDA's own numbers:** quarterly totals match FDA's API
    exactly ([details](docs/validation.md)).
-   **Top reactions match FDA:** 9 of 10 for ADALIMUMAB and 8 of 10 for
    SEMAGLUTIDE. Small differences are expected, because FDA's API
    counts every drug in a report, not only the suspect drug.
-   **Rerun:** running a quarter again gives exactly the same results.
-   **Skip:** when nothing has changed, the run stops after 3 seconds.
-   **FDA update:** a changed quarter was detected and reprocessed
    automatically.
-   **Failure:** when a check fails, the published data stays as it was.
-   **All 57 tests pass.**

## Getting Started

The complete setup instructions are in [`SETUP.md`](SETUP.md). The main
steps are:

1.  **Install the tools:** Python 3.11, Java 17 and Docker.

2.  **Prepare AWS:** Create the S3 bucket and the IAM user. The policy is
    in `aws/`.

3.  **Configure environment variables:** Copy `.env.example` to `.env`
    and enter your own AWS settings. Do not commit `.env`.

4.  **Start Airflow and run the pipeline:**

    ``` bash
    docker compose up -d --build
    ```

    Open <http://localhost:8080> and trigger the
    `drug_events_quarterly_pipeline` DAG.

## Repository Structure

``` text
Drug-Side-Effects-Platform/
├── airflow/              # Airflow DAG and Dockerfile
├── src/drug_safety/      # Download, Spark jobs and data checks
├── sql/                  # Spark SQL for the findings
├── benchmarks/           # pandas vs PySpark test
├── aws/                  # IAM policy
├── tests/                # pytest
├── scripts/              # Helper scripts
├── docs/                 # Diagrams, charts, findings
├── docker-compose.yaml
├── SETUP.md
└── RUNBOOK.md
```

## Limitations and Next Steps

-   **Reports, not proof:** a report means someone suspected the drug,
    not that it caused the problem. The findings show where to look, not
    what is proven.
-   **No usage numbers:** FDA data does not say how many people take
    each drug, so a popular drug always gets more reports. **Next step:**
    join Medicare Part D prescription counts (CMS) to get reports per
    100,000 patients.
-   **Bursts from news and lawsuits:** ETONOGESTREL went from 379 to
    10,151 reports per quarter within nine months. **Next step:** flag drugs whose
    reports jump more than 3x in a quarter, so a spike is reviewed
    before it is trusted.
-   **The same case sent twice:** a doctor and the drug company can both
    report the same patient, and FDA gives them different IDs. **Next
    step:** match reports on age, sex, date, drugs and reactions to
    find likely duplicates.
-   **Similar problems counted separately:** NAUSEA, VOMITING and
    DIARRHOEA are separate terms, so a stomach problem is spread across
    several rows. **Next step:** group terms with FDA's medical
    dictionary (MedDRA).
-   **Hand-built publishing:** the manifest files do what table formats
    like **Delta Lake** or **Apache Iceberg** do for you. **Next step:**
    move the gold tables to Iceberg to get the same safety plus history
    of every version.
-   **Spark runs on one machine:** four quarters take 2.5 minutes, but
    the full history since 2004 (21 million reports) is too much for one
    laptop.
    **Next step:** run the same jobs on **AWS EMR or Glue**; only the
    settings change, not the code.

## Author

**Hariharan Nadanasabapathi**
