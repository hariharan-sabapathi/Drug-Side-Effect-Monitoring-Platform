from pathlib import Path

import pytest

pytest.importorskip("airflow.models", reason="Airflow is not installed (installed in CI and in Docker)")

DAGS = Path(__file__).resolve().parents[1] / "airflow" / "dags"
TASKS = [
    "resolve_quarter",
    "check_published",
    "ingest",
    "bronze_job",
    "silver_job",
    "gold_job",
    "record_state",
]


@pytest.fixture(scope="module")
def dag():
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    return bag.get_dag("drug_events_quarterly_pipeline")


def test_dag_has_seven_tasks_in_order(dag):
    assert dag is not None
    assert sorted(t.task_id for t in dag.tasks) == sorted(TASKS)
    for upstream, downstream in zip(TASKS, TASKS[1:], strict=False):
        assert dag.get_task(downstream).upstream_task_ids == {upstream}


def test_dag_settings(dag):
    assert dag.catchup is False and dag.max_active_runs == 1
    assert dag.default_args["retries"] == 2
    assert dag.default_args["retry_delay"].total_seconds() == 300
    assert set(dag.params.keys()) == {"quarter", "force_reload"}
    assert dag.get_task("check_published").__class__.__name__ == "ShortCircuitOperator"


def test_spark_commands_use_xcom_run_id(dag):
    cmd = dag.get_task("bronze_job").bash_command
    assert "spark-submit" in cmd and "bronze_job.py" in cmd
    assert "resolve_quarter" in cmd and "--expected-count" in cmd and "--export-date" in cmd
