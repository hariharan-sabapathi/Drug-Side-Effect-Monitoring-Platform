import gzip
import json
import zipfile

import pytest

from drug_safety.ingest import download
from drug_safety.storage.lake import get_lake
from tests.helpers import FakeDownloader, build_source, good_reports, write_fda_zip


def test_zip_to_jsonl_gz_streams_one_report_per_line(tmp_path):
    reports = good_reports()
    z = write_fda_zip(tmp_path / "drug-event-0001-of-0001.json.zip", reports)
    out = tmp_path / "out.jsonl.gz"
    assert download.zip_to_jsonl_gz(z, out) == len(reports) == 23
    with gzip.open(out, "rt") as f:
        lines = f.read().splitlines()
    assert len(lines) == 23
    assert json.loads(lines[0]) == reports[0]  # identical content, one per line


def test_broken_zip_fails(tmp_path):
    bad = tmp_path / "bad.json.zip"
    bad.write_bytes(b"not a zip")
    with pytest.raises(download.IngestError, match="not a valid zip"):
        download.check_zip(bad)
    empty = tmp_path / "empty.json.zip"
    with zipfile.ZipFile(empty, "w"):
        pass
    with pytest.raises(download.IngestError, match="expected 1 JSON"):
        download.check_zip(empty)


def test_ingest_quarter_lands_files_and_skips_on_rerun(tmp_path, monkeypatch):
    index, files = build_source(tmp_path)
    fake = FakeDownloader(files)
    monkeypatch.setattr(download, "download", fake)
    lake = get_lake(str(tmp_path / "lake"))

    result = download.ingest_quarter("2025q2", index.files("2025q2"), "2026-12-14", lake, workers=2)
    assert result["landing_count"] == result["index_count"] == 23
    assert result["files"] == 2 and result["files_downloaded"] == 2
    keys = lake.list_keys("landing/drug_events/quarter=2025q2/export=2026-12-14")
    assert sum(k.endswith(".jsonl.gz") for k in keys) == 2
    assert sum(k.endswith(".json.zip") for k in keys) == 2

    again = download.ingest_quarter("2025q2", index.files("2025q2"), "2026-12-14", lake)
    assert again["files_downloaded"] == 0 and len(fake.calls) == 2  # nothing downloaded again


def test_count_mismatch_fails(tmp_path, monkeypatch):
    index, files = build_source(tmp_path)
    entry = index.files("2025q2")[0]
    wrong = type(entry)(url=entry.url, size_mb=entry.size_mb, records=entry.records + 1)
    monkeypatch.setattr(download, "download", FakeDownloader(files))
    with pytest.raises(download.IngestError, match="the index says"):
        download.ingest_quarter("2025q2", [wrong], "2026-12-14", get_lake(str(tmp_path / "lake")))
