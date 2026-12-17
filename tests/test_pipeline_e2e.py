"""End to end on a local lake: ingest -> bronze -> silver -> gold -> publish,
plus the four validation scenarios (rerun, skip, change, failure)."""

import json

import pytest
from pyspark.sql import SparkSession

from drug_safety import pipeline
from drug_safety.common import settings
from drug_safety.ingest import download
from drug_safety.spark.checks import DataCheckError
from drug_safety.storage import manifests
from drug_safety.storage.lake import get_lake
from tests.helpers import FakeDownloader, build_source


@pytest.fixture
def env(tmp_path, monkeypatch, spark):
    index, files = build_source(tmp_path)
    fake = FakeDownloader(files)
    monkeypatch.setattr(download, "download", fake)
    monkeypatch.setattr(settings, "START_QUARTER", "2025q2")
    # the fixture has edge cases on purpose (1 of 20 reports without reactions, 1 without
    # a suspect drug), so the share thresholds are lowered for these tests
    monkeypatch.setattr(settings, "MIN_SHARE_WITH_REACTION", 0.9)
    monkeypatch.setattr(settings, "MIN_SHARE_WITH_SUSPECT", 0.9)
    lake = get_lake(str(tmp_path / "lake"))
    return index, lake, fake


def run(env, run_id, quarter="2025q2", force=False, min_reports=1):
    index, lake, _ = env
    return pipeline.run_local(quarter, force, min_reports=min_reports, index=index, lake=lake, run_id=run_id)


def gold_rows(lake, table, quarter="2025q2"):
    spark = SparkSession.getActiveSession()
    df = spark.read.parquet(manifests.published_path(table, quarter, lake))
    return sorted(tuple(r) for r in df.collect())


def test_publish_rerun_skip_change_failure(env):
    index, lake, fake = env

    # 1. first run publishes the quarter
    m1 = run(env, "20261215T100000")
    rc = m1["row_counts"]
    assert rc["index"] == rc["landing"] == rc["bronze"] == 23
    assert rc["silver_reports"] == 20 == rc["bronze"] - m1["older_versions_removed"]
    assert rc["quarterly_overview"] == 1 and rc["drug_safety_summary"] > 0
    summary_1 = gold_rows(lake, "gold_drug_safety_summary")

    # 2. skip: param quarter already published, unchanged, no force_reload
    assert run(env, "20261215T110000") is None
    # ...and a scheduled run (no param) with everything published is skipped too
    assert pipeline.run_local(None, index=index, lake=lake, run_id="20261215T110500") is None

    # 3. rerun with force_reload: same gold numbers, manifest points to the new run,
    #    landing files are reused (nothing downloaded again)
    m2 = run(env, "20261215T120000", force=True)
    assert m2["run_id"] == "20261215T120000" != m1["run_id"]
    assert gold_rows(lake, "gold_drug_safety_summary") == summary_1
    assert len(fake.calls) == 2

    # 4. change: pretend FDA changed the quarter (edit the stored fingerprint)
    stored = manifests.read_manifest("2025q2", lake)
    stored["source_fingerprint"]["records"] -= 1
    manifests.write_manifest(stored, lake)
    res = pipeline.resolve(None, "x", index, lake)
    assert (res["quarter"], res["reason"]) == ("2025q2", "changed")
    m3 = pipeline.run_local(None, min_reports=1, index=index, lake=lake, run_id="20261215T130000")
    assert m3["reason"] == "changed" and m3["run_id"] == "20261215T130000"
    change = json.loads(lake.read_text(settings.CHANGES_LOG_KEY).splitlines()[-1])
    assert change["quarter"] == "2025q2" and change["report_change"] == 1

    # cleanup kept only the last 2 runs
    runs = lake.list_dirs("silver/reports/quarter=2025q2")
    assert runs == ["run_id=20261215T120000", "run_id=20261215T130000"]

    # 5. failure: a silver check fails -> exception, old run stays published
    with pytest.raises(DataCheckError, match="min_reports_per_quarter"):
        run(env, "20261215T140000", force=True, min_reports=10_000)
    assert manifests.read_manifest("2025q2", lake)["run_id"] == "20261215T130000"
    assert gold_rows(lake, "gold_drug_safety_summary") == summary_1


def test_corrupt_landing_file_fails_bronze(env, tmp_path):
    from drug_safety.spark import bronze_job

    _, lake, _ = env
    lake.write_text("landing/drug_events/quarter=2025q2/export=x/jsonl/a.jsonl.gz", "")
    bad = tmp_path / "bad.jsonl"
    bad.write_text('{"safetyreportid": "1"}\n{"broken\n')
    import gzip
    import shutil

    with open(bad, "rb") as src, gzip.open(tmp_path / "a.jsonl.gz", "wb") as dst:
        shutil.copyfileobj(src, dst)
    lake.upload_file(tmp_path / "a.jsonl.gz", "landing/drug_events/quarter=2025q2/export=x/jsonl/a.jsonl.gz")
    with pytest.raises(DataCheckError, match="corrupt_rows_share"):
        bronze_job.run(
            [
                "--quarter",
                "2025q2",
                "--run-id",
                "r",
                "--lake",
                lake.root,
                "--export-date",
                "x",
                "--expected-count",
                "2",
            ]
        )


def test_signals_window_spans_published_quarters(env, tmp_path, monkeypatch):
    """Publish two quarters; reaction_signals of the second covers both."""
    monkeypatch.setattr(settings, "MIN_SIGNAL_REPORTS", 1)
    index_q2, lake, fake = env
    index_q3, files_q3 = build_source(tmp_path / "q3", quarter="2025q3")
    fake.files.update(files_q3)
    index_q2.quarters.update(index_q3.quarters)
    run(env, "20261215T100000", quarter="2025q2")
    m = run(env, "20261215T110000", quarter="2025q3")
    assert m["signal_window"] == ["2025q2", "2025q3"]
    spark = SparkSession.getActiveSession()
    signals = spark.read.parquet(manifests.latest_signals_path(lake))
    # the same report ids exist in both quarters: each is counted once
    assert signals.agg({"total_reports": "max"}).first()[0] == 19
