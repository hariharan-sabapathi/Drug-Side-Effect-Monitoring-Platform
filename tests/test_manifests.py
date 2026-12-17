import json

import pytest

from drug_safety import pipeline
from drug_safety.storage import manifests
from drug_safety.storage.lake import get_lake

FP = {"files": 2, "records": 23, "size_mb": 0.01}


@pytest.fixture
def lake(tmp_path):
    return get_lake(str(tmp_path / "lake"))


def _manifest(q="2025q2", run_id="20261215T103000", **kw):
    return {
        "quarter": q,
        "run_id": run_id,
        "fda_export_date": "2026-12-14",
        "source_fingerprint": FP,
        "row_counts": {"index": 23},
        "checks": "passed",
        "published_at": "2026-12-15T10:41:12Z",
        **kw,
    }


def test_write_read_and_published_path(lake):
    assert manifests.read_manifest("2025q2", lake) is None
    with pytest.raises(LookupError):
        manifests.published_path("silver_reports", "2025q2", lake)
    manifests.write_manifest(_manifest(), lake)
    assert manifests.read_manifest("2025q2", lake)["run_id"] == "20261215T103000"
    path = manifests.published_path("silver_reports", "2025q2", lake)
    assert path.endswith("silver/reports/quarter=2025q2/run_id=20261215T103000")
    assert list(manifests.list_published(lake)) == ["2025q2"]


def test_manifest_requires_fields(lake):
    with pytest.raises(ValueError, match="missing"):
        manifests.write_manifest({"quarter": "2025q2"}, lake)


def test_latest_signals_path_uses_newest_publish(lake):
    manifests.write_manifest(_manifest("2025q2", "r1", published_at="2026-12-15T10:00:00Z"), lake)
    manifests.write_manifest(_manifest("2025q3", "r2", published_at="2026-12-15T09:00:00Z"), lake)
    assert manifests.latest_signals_path(lake).endswith("quarter=2025q2/run_id=r1")


def test_run_stats_do_not_count_as_published(lake):
    manifests.write_run_stats("2025q2", "r1", "bronze", {"bronze_rows": 1}, lake)
    assert manifests.list_published(lake) == {}
    assert manifests.read_run_stats("2025q2", "r1", lake) == {"bronze": {"bronze_rows": 1}}


def test_fingerprints_match():
    assert manifests.fingerprints_match(FP, dict(FP))
    assert not manifests.fingerprints_match(FP, {**FP, "records": 22})
    assert not manifests.fingerprints_match(FP, None)


def test_append_change(lake):
    manifests.append_change({"quarter": "2025q2", "report_change": 5}, lake)
    manifests.append_change({"quarter": "2025q3", "report_change": -1}, lake)
    lines = lake.read_text("_manifests/drug_events/changes.jsonl").splitlines()
    assert [json.loads(x)["quarter"] for x in lines] == ["2025q2", "2025q3"]


def test_cleanup_keeps_last_two_and_published(lake, tmp_path):
    for run in ("20261201T000000", "20261202T000000", "20261203T000000"):
        lake.write_text(f"silver/reports/quarter=2025q2/run_id={run}/part-0.parquet", "x")
    deleted = manifests.cleanup_old_runs("2025q2", "20261203T000000", keep=2, lake=lake)
    assert deleted == ["silver/reports/quarter=2025q2/run_id=20261201T000000"]
    left = lake.list_dirs("silver/reports/quarter=2025q2")
    assert left == ["run_id=20261202T000000", "run_id=20261203T000000"]


def test_landing_can_never_be_deleted(lake):
    lake.write_text("landing/drug_events/quarter=2025q2/x.txt", "x")
    with pytest.raises(PermissionError):
        lake.delete_prefix("landing/drug_events")


def _stats(lake, q, run_id):
    manifests.write_run_stats(
        q, run_id, "bronze", {"rows_read": 23, "bronze_rows": 23, "corrupt_rows": 0, "seconds": 1}, lake
    )
    manifests.write_run_stats(
        q,
        run_id,
        "silver",
        {
            "bronze_rows": 23,
            "silver_reports": 20,
            "older_versions_removed": 3,
            "silver_drugs": 30,
            "silver_reactions": 30,
            "drug_name_sources": {},
            "seconds": 1,
        },
        lake,
    )
    manifests.write_run_stats(
        q,
        run_id,
        "gold",
        {"row_counts": {"gold_quarterly_overview": 1}, "signal_window": [q], "seconds": 1},
        lake,
    )


def _ingest(fp=FP):
    return {"index_count": 23, "landing_count": 23, "fda_export_date": "2026-12-14", "source_fingerprint": fp}


def test_record_state_publishes_and_logs_changes(lake):
    res = {"quarter": "2025q2", "run_id": "r1", "reason": "param"}
    _stats(lake, "2025q2", "r1")
    m = pipeline.record_state(res, _ingest(), lake)
    assert m["row_counts"]["silver_reports"] == 20 and m["older_versions_removed"] == 3
    assert lake.read_text("_manifests/drug_events/changes.jsonl") is None
    # FDA re-exported the quarter with one more report
    _stats(lake, "2025q2", "r2")
    new_fp = {**FP, "records": 24}
    m2 = pipeline.record_state({**res, "run_id": "r2", "reason": "changed"}, _ingest(new_fp), lake)
    assert manifests.read_manifest("2025q2", lake)["run_id"] == "r2" == m2["run_id"]
    change = json.loads(lake.read_text("_manifests/drug_events/changes.jsonl"))
    assert change["report_change"] == 1 and change["old_run_id"] == "r1"


def test_record_state_refuses_unfinished_or_broken_runs(lake):
    res = {"quarter": "2025q2", "run_id": "r1", "reason": "new"}
    manifests.write_run_stats("2025q2", "r1", "bronze", {"rows_read": 23}, lake)
    with pytest.raises(pipeline.PublishError, match="silver stats missing"):
        pipeline.record_state(res, _ingest(), lake)
    _stats(lake, "2025q2", "r1")
    with pytest.raises(pipeline.PublishError, match="count chain"):
        pipeline.record_state(res, {**_ingest(), "landing_count": 22}, lake)
    assert manifests.read_manifest("2025q2", lake) is None
