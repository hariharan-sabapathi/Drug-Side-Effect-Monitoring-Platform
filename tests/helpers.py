"""Build FDA-style zip files and a fake index from the hand-made fixture."""

import json
import shutil
import zipfile
from pathlib import Path

from drug_safety.ingest import fda_index
from tests.conftest import SAMPLE

URL = "https://download.open.fda.gov/drug/event/{q}/drug-event-{i:04d}-of-{n:04d}.json.zip"


def good_reports() -> list[dict]:
    reports = []
    for line in SAMPLE.read_text().splitlines():
        try:
            reports.append(json.loads(line))
        except json.JSONDecodeError:
            continue  # the deliberately broken line
    return reports


def write_fda_zip(path: Path, reports: list[dict]) -> Path:
    """One big JSON object, exactly like FDA's files."""
    body = {
        "meta": {"results": {"skip": 0, "limit": len(reports), "total": len(reports)}},
        "results": reports,
    }
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(path.name.removesuffix(".zip"), json.dumps(body, indent=1))
    return path


def build_source(tmp: Path, quarter: str = "2025q2", splits=(12,), export_date="2026-12-14"):
    """Split the fixture into FDA-style zips; return (IndexSnapshot, {url: zip path})."""
    reports = good_reports()
    chunks, start = [], 0
    for size in [*splits, len(reports)]:
        if start < len(reports):
            chunks.append(reports[start : start + size] if size else reports[start:])
            start += size
    chunks = [c for c in chunks if c]
    files, parts = {}, []
    src = tmp / "fda" / quarter
    src.mkdir(parents=True, exist_ok=True)
    for i, chunk in enumerate(chunks, 1):
        url = URL.format(q=quarter, i=i, n=len(chunks))
        path = write_fda_zip(src / url.rsplit("/", 1)[-1], chunk)
        files[url] = path
        parts.append({"file": url, "records": len(chunk), "size_mb": f"{path.stat().st_size / 2**20:.4f}"})
    index = {"results": {"drug": {"event": {"export_date": export_date, "partitions": parts}}}}
    return fda_index.parse_index(index), files


class FakeDownloader:
    """Stands in for download.download(): copies the local zip, counts calls."""

    def __init__(self, files: dict):
        self.files, self.calls = files, []

    def __call__(self, url, dest, retries=None):
        self.calls.append(url)
        shutil.copyfile(self.files[url], dest)
        return dest
