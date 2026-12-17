# RUNBOOK

How to run, rerun, backfill and fix the pipeline. For first-time setup (AWS, tools,
VS Code) see [SETUP.md](SETUP.md).

## 1. What a run does

DAG `drug_events_quarterly_pipeline`, weekly on Mondays 06:00 UTC, `max_active_runs=1`,
`catchup=False`, 2 retries 5 minutes apart.

| # | Task | Does | Writes |
|---|---|---|---|
| 1 | `resolve_quarter` | Reads `download.json`. Picks the `quarter` param, else the newest unpublished quarter, else the oldest published quarter whose fingerprint changed. Also creates `run_id` (run start time). | XCom |
| 2 | `check_published` | Short-circuit: skips the rest when there's nothing to do | – |
| 3 | `ingest` | Downloads each zip, checks it, streams JSON → JSONL.gz, checks the count against the index, uploads both | `landing/…/export=<date>/` |
| 4 | `bronze_job` | `spark-submit`: explicit schema, corrupt-row and count checks | `bronze/reports/quarter=/run_id=` |
| 5 | `silver_job` | `spark-submit`: latest version only, posexplode, decode, data checks | `silver/{reports,report_drugs,report_reactions}/…` |
| 6 | `gold_job` | `spark-submit`: 5 gold tables (signals over the last 4 published quarters) | `gold/<table>/…` |
| 7 | `record_state` | Checks the count chain, **writes the manifest (publish)**, logs FDA changes, deletes run folders older than the last 2 | `_manifests/drug_events/<q>.json`, `changes.jsonl` |

Each job also writes its counts to `_manifests/drug_events/runs/<q>/<run_id>/<job>.json`.
`record_state` reads them to build the manifest.

**Nothing is visible to readers until step 7.** Readers (gold job, analysis, validation,
benchmark) resolve paths only through `manifests.published_path()` /
`manifests.latest_signals_path()`.

## 2. Everyday operations

| Goal | Airflow | Without Airflow |
|---|---|---|
| Process one quarter | `scripts/backfill.sh 2025q4 2025q4` | `python -m drug_safety.pipeline --quarter 2025q4` |
| Reprocess a quarter (new run_id, landing reused) | `FORCE=true scripts/backfill.sh 2025q4 2025q4` | `… --quarter 2025q4 --force-reload` |
| Backfill a range | `scripts/backfill.sh 2025q4 2026q3` | loop over quarters |
| What would the weekly run do? | trigger with no conf | `python -m drug_safety.pipeline` |
| Trigger from the UI | ▶ *Trigger DAG w/ config* → `{"quarter": "2025q4", "force_reload": true}` | – |

**Unpausing the DAG starts one scheduled run immediately** (the latest Monday interval). With no
param it takes the newest unpublished quarter. Backfill runs queue behind it.

What's published right now:
```bash
aws s3 ls s3://$BUCKET_NAME/_manifests/drug_events/
```
```bash
aws s3 cp s3://$BUCKET_NAME/_manifests/drug_events/2025q4.json -
```
```bash
aws s3 cp s3://$BUCKET_NAME/_manifests/drug_events/changes.jsonl -
```

## 3. Timings (measured; see README)

On a 4-CPU machine, one quarter took 6–7 minutes end to end: ~4.5 min ingest (29–36 files,
4 at a time; network bound), ~35 s bronze, ~35 s silver, 50–120 s gold
(gold grows as more quarters feed the 4-quarter signal ratios). Reprocessing a quarter that is
already landed takes 3–4.5 minutes. Against S3 from a laptop,
ingest is bound by your upload speed (~5.6 GB per quarter).

## 4. When FDA changes an old quarter

Nothing to do: the next weekly run compares each published quarter's fingerprint
(`files`, `records`, `size_mb` from `download.json`) with its manifest. The oldest changed quarter
inside the window (`START_QUARTER` onwards) is downloaded into a new `export=<date>/` folder,
reprocessed into a new `run_id`, and published. A line is added to `changes.jsonl`. One changed
quarter is handled per run, so several changed quarters take several weeks (or trigger them by hand).

To simulate a change (validation test): download the manifest, subtract 1 from
`source_fingerprint.records`, upload it again, and trigger the DAG with no conf.

## 5. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `check_published` skipped everything | Quarter is published and unchanged | Use `force_reload: true` if you really want to reprocess |
| `ingest` fails with `N reports in the file, the index says M` | FDA replaced the file between reading the index and downloading it, or the download was cut | Just retry (Airflow retries twice). Files already landed are skipped. |
| `ingest` fails with `not a valid zip` | Truncated download | Retry |
| `bronze_job` fails `bronze_rows_equal_landing` | Landing folder holds files from a different run of the same export | Check `landing/.../jsonl/`; landing is write-once, so open an issue rather than deleting |
| `bronze_job` fails `corrupt_rows_share` | FDA sent malformed JSON | Inspect `_corrupt_record` rows in a notebook; raise `MAX_CORRUPT_SHARE` only if justified |
| `silver_job` fails `min_reports_per_quarter` | Partial quarter, or `--max-files` used | Lower `MIN_REPORTS_PER_QUARTER` only for dev lakes |
| `silver_job` fails `drug_role_allowed_values` / `reporter_type_allowed_values` | FDA introduced a new code | Add it to `settings.py`, plus a test |
| Task killed, `exit code -9` / `Java heap space` | Docker memory too low | Docker Desktop → Resources → Memory ≥ 8 GB; or `SPARK_DRIVER_MEMORY=4g` in `.env` |
| `ClassNotFoundException: org.apache.hadoop.fs.s3a.S3AFileSystem` | S3 jars missing | Laptop: `scripts/get_s3_jars.sh`. Docker: rebuild the image |
| `NoSuchMethodError` (AWS / Hadoop classes) | Jar versions don't match PySpark's Hadoop | Use the versions the Dockerfile/script compute; never mix |
| `AccessDenied` on `DeleteObject` | Cleanup or Spark temp files outside bronze/silver/gold | Check the IAM policy matches `aws/iam_policy.json` |
| `PYTHON_VERSION_MISMATCH` | Spark workers use another Python | Run from the venv; `session.py` sets `PYSPARK_PYTHON` to the current interpreter |
| `Permission denied: /opt/airflow/logs/...` | Log folder owned by root | `docker compose down && docker compose up -d` (airflow-init fixes ownership); on Linux set `AIRFLOW_UID=$(id -u)` in `.env` |
| `DagNotFound` from the CLI right after start | Scheduler hasn't parsed the DAG yet | Wait 30 s (`backfill.sh` waits for you) |

## 6. A failed run

A failed run never changes what's published: the manifest still points to the previous run.
Fix the cause, then **Clear** the failed task in the UI (downstream tasks rerun; the run keeps its
`run_id`, and each job overwrites only its own run folder). Or trigger a fresh run.
Unpublished run folders from failed runs are removed by the cleanup of a later successful run
(the last 2 run folders are kept).

## 7. Clean up / start over

- Airflow state only: `docker compose down -v`
- Dev lake: `rm -rf lake-dev`
- S3 (careful; the pipeline user can't delete `landing/`, so use an admin user):
  `aws s3 rm s3://$BUCKET_NAME --recursive`

## 8. Configuration (env vars, see `src/drug_safety/common/settings.py`)

| Variable | Default | Meaning |
|---|---|---|
| `BUCKET_NAME` / `LAKE_URI` | – | Lake root: `s3://bucket` or a local path |
| `AWS_REGION` | `us-east-1` | Bucket region |
| `S3_ENDPOINT_URL` | empty | MinIO / LocalStack endpoint (testing) |
| `START_QUARTER` | `2025q4` | Window for "new" and "changed" detection |
| `INGEST_WORKERS` | `3` | Files downloaded/converted in parallel |
| `SPARK_DRIVER_MEMORY` | `6g` (Docker) / `4g` (laptop) | Spark local driver memory |
| `MIN_REPORTS_PER_QUARTER` | `250000` | Silver check |
| `MIN_SHARE_WITH_SUSPECT` / `MIN_SHARE_WITH_REACTION` | `0.95` / `0.99` | Silver checks |
| `MAX_CORRUPT_SHARE` | `0.0001` | Bronze check (0.01 %) |
| `MIN_DRUG_REPORTS_FOR_RANK` | `100` | Gold ranking threshold |
| `MIN_SIGNAL_REPORTS` | `20` | Gold signal threshold |
| `KEEP_RUNS` | `2` | Run folders kept per quarter and table |
