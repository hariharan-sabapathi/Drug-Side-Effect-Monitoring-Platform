"""drug_events_quarterly_pipeline

Weekly. Each run reads openFDA's download.json once and either processes a new
quarter, reprocesses a quarter FDA changed, or skips.

    resolve_quarter >> check_published >> ingest >> bronze_job >> silver_job >> gold_job >> record_state

Params:
    quarter       optional, e.g. "2025q2" (backfill / reprocess one quarter)
    force_reload  reprocess even if the quarter is published and unchanged
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta

from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, ShortCircuitOperator

from airflow import DAG

SRC_DIR = os.environ.get("DRUG_SAFETY_SRC", "/opt/airflow/src")
JOBS_DIR = f"{SRC_DIR}/drug_safety/spark"
DRIVER_MEMORY = os.environ.get("SPARK_DRIVER_MEMORY", "6g")

RESOLVED = "ti.xcom_pull(task_ids='resolve_quarter')"
INGESTED = "ti.xcom_pull(task_ids='ingest')"


def _resolve_quarter(params, dag_run, **_):
    from drug_safety import pipeline

    started = dag_run.start_date or datetime.now(UTC)
    run_id = pipeline.new_run_id(started)
    return pipeline.resolve(params.get("quarter") or None, run_id)


def _check_published(params, ti, **_):
    from drug_safety import pipeline

    resolution = ti.xcom_pull(task_ids="resolve_quarter")
    return pipeline.check_published(resolution, bool(params.get("force_reload")))


def _ingest(ti, **_):
    from drug_safety import pipeline

    return pipeline.ingest(ti.xcom_pull(task_ids="resolve_quarter"))


def _record_state(ti, **_):
    from drug_safety import pipeline

    manifest = pipeline.record_state(
        ti.xcom_pull(task_ids="resolve_quarter"), ti.xcom_pull(task_ids="ingest")
    )
    return {"quarter": manifest["quarter"], "run_id": manifest["run_id"]}


def spark_submit(job: str, extra: str = "") -> str:
    return (
        "set -euo pipefail; "
        f"spark-submit --master 'local[2]' --driver-memory {DRIVER_MEMORY} "
        "--conf spark.ui.showConsoleProgress=false "
        f"{JOBS_DIR}/{job}.py "
        f"--quarter {{{{ {RESOLVED}['quarter'] }}}} "
        f"--run-id {{{{ {RESOLVED}['run_id'] }}}} {extra}"
    )


default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="drug_events_quarterly_pipeline",
    description="openFDA drug adverse events -> S3 landing -> bronze -> silver -> gold",
    doc_md=__doc__,
    schedule="0 6 * * 1",  # Mondays 06:00 UTC
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        "quarter": Param(
            None,
            type=["null", "string"],
            description="Quarter to process, e.g. 2025q2. Empty = newest unpublished or changed.",
        ),
        "force_reload": Param(False, type="boolean", description="Reprocess even if unchanged."),
    },
    tags=["openfda", "spark", "s3"],
) as dag:
    resolve_quarter = PythonOperator(task_id="resolve_quarter", python_callable=_resolve_quarter)

    check_published = ShortCircuitOperator(task_id="check_published", python_callable=_check_published)

    ingest = PythonOperator(task_id="ingest", python_callable=_ingest, execution_timeout=timedelta(hours=4))

    bronze_job = BashOperator(
        task_id="bronze_job",
        bash_command=spark_submit(
            "bronze_job",
            f"--export-date {{{{ {INGESTED}['fda_export_date'] }}}} "
            f"--expected-count {{{{ {INGESTED}['landing_count'] }}}}",
        ),
        execution_timeout=timedelta(hours=3),
    )

    silver_job = BashOperator(
        task_id="silver_job",
        bash_command=spark_submit("silver_job"),
        execution_timeout=timedelta(hours=2),
    )

    gold_job = BashOperator(
        task_id="gold_job",
        bash_command=spark_submit("gold_job"),
        execution_timeout=timedelta(hours=2),
    )

    record_state = PythonOperator(task_id="record_state", python_callable=_record_state)

    (resolve_quarter >> check_published >> ingest >> bronze_job >> silver_job >> gold_job >> record_state)
