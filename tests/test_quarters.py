import pytest

from drug_safety.ingest import fda_index, quarters

URL = "https://download.open.fda.gov/drug/event/{q}/drug-event-{i:04d}-of-{n:04d}.json.zip"


def make_index(spec: dict[str, list[int]], export_date="2026-12-14") -> dict:
    """A small download.json: {quarter: [records per file]}."""
    parts = []
    for q, records in spec.items():
        for i, rec in enumerate(records, 1):
            parts.append(
                {
                    "display_name": f"{q} part {i}",
                    "file": URL.format(q=q, i=i, n=len(records)),
                    "size_mb": "10.50",
                    "records": rec,
                }
            )
    parts.append(
        {
            "display_name": "All other",
            "records": 5,
            "size_mb": "1.0",
            "file": "https://download.open.fda.gov/drug/event/all_other/drug-event-0001-of-0001.json.zip",
        }
    )
    return {
        "results": {"drug": {"event": {"export_date": export_date, "total_records": 0, "partitions": parts}}}
    }


SPEC = {"2025q3": [100, 50], "2025q4": [100], "2026q1": [100, 20], "2026q2": [70]}


def manifest(q, fp):
    return {"quarter": q, "run_id": "r1", "source_fingerprint": fp, "checks": "passed"}


@pytest.fixture
def index():
    return fda_index.parse_index(make_index(SPEC))


def test_parse_index(index):
    assert set(index.quarters) == set(SPEC)  # all_other is ignored
    assert index.export_date == "2026-12-14"
    assert index.fingerprint("2026q1") == {"files": 2, "records": 120, "size_mb": 21.0}
    assert index.files("2025q3")[0].name == "drug-event-0001-of-0002"
    with pytest.raises(LookupError):
        index.files("2019q1")


def test_param_wins(index):
    r = quarters.resolve_quarter(index, {}, "2025q3", start_quarter="2025q4")
    assert (r["quarter"], r["reason"]) == ("2025q3", "param")
    with pytest.raises(ValueError):
        quarters.resolve_quarter(index, {}, "2025-Q3")


def test_newest_unpublished_in_window(index):
    r = quarters.resolve_quarter(index, {}, None, start_quarter="2025q4")
    assert (r["quarter"], r["reason"]) == ("2026q2", "new")
    published = {"2026q2": manifest("2026q2", index.fingerprint("2026q2"))}
    r = quarters.resolve_quarter(index, published, None, start_quarter="2025q4")
    assert (r["quarter"], r["reason"]) == ("2026q1", "new")


def test_oldest_changed_quarter(index):
    published = {q: manifest(q, index.fingerprint(q)) for q in ("2025q4", "2026q1", "2026q2")}
    r = quarters.resolve_quarter(index, published, None, start_quarter="2025q4")
    assert r["reason"] == "none" and r["quarter"] is None
    # FDA re-exported 2026q1 and 2026q2: the oldest changed one is picked
    published["2026q1"]["source_fingerprint"] = {"files": 2, "records": 119, "size_mb": 21.0}
    published["2026q2"]["source_fingerprint"] = {"files": 1, "records": 69, "size_mb": 10.5}
    r = quarters.resolve_quarter(index, published, None, start_quarter="2025q4")
    assert (r["quarter"], r["reason"]) == ("2026q1", "changed")
    assert r["published_fingerprint"]["records"] == 119 and r["source_fingerprint"]["records"] == 120


def test_changes_outside_window_are_ignored(index):
    published = {q: manifest(q, index.fingerprint(q)) for q in SPEC}
    published["2025q3"]["source_fingerprint"] = {"files": 9, "records": 1, "size_mb": 1}
    r = quarters.resolve_quarter(index, published, None, start_quarter="2025q4")
    assert r["reason"] == "none"


def test_should_process(index):
    fp = index.fingerprint("2026q2")
    assert not quarters.should_process({"quarter": None, "reason": "none"})
    assert quarters.should_process({"quarter": "2026q2", "reason": "new"})
    assert quarters.should_process({"quarter": "2026q2", "reason": "changed"})
    same = {"quarter": "2026q2", "reason": "param", "source_fingerprint": fp, "published_fingerprint": fp}
    assert not quarters.should_process(same)
    assert quarters.should_process(same, force_reload=True)
    never = {**same, "published_fingerprint": None}
    assert quarters.should_process(never)


def test_quarter_helpers():
    assert quarters.quarters_between("2025q4", "2026q3") == ["2025q4", "2026q1", "2026q2", "2026q3"]
    assert quarters.quarter_bounds("2025q2") == ("20250401", "20250630")
    assert quarters.quarter_bounds("2025q4") == ("20251001", "20251231")
    assert quarters.is_quarter("2025q2") and not quarters.is_quarter("all_other")
    assert quarters.in_window("2026q1", "2025q4") and not quarters.in_window("2025q3", "2025q4")
