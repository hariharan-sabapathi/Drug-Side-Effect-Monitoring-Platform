"""Read openFDA's file index (download.json) and list the files of a quarter.

Never guess file names: the index is the only source of truth for which files
exist, how big they are and how many reports each one holds.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

import requests

from drug_safety.common import settings

_QUARTER_IN_URL = re.compile(r"/drug/event/(\d{4}q[1-4])/")


@dataclass(frozen=True)
class FileEntry:
    url: str
    size_mb: float
    records: int

    @property
    def name(self) -> str:
        """drug-event-0001-of-0028 (no extension)."""
        return self.url.rsplit("/", 1)[-1].removesuffix(".json.zip")


@dataclass
class IndexSnapshot:
    export_date: str
    quarters: dict[str, list[FileEntry]] = field(default_factory=dict)

    def files(self, quarter: str) -> list[FileEntry]:
        if quarter not in self.quarters:
            raise LookupError(f"quarter {quarter} is not in the openFDA index")
        return self.quarters[quarter]

    def fingerprint(self, quarter: str) -> dict:
        return fingerprint(self.files(quarter))


def fingerprint(files: list[FileEntry]) -> dict:
    """Small summary of a quarter: if FDA re-exports it, this changes."""
    return {
        "files": len(files),
        "records": sum(f.records for f in files),
        "size_mb": round(sum(f.size_mb for f in files), 2),
    }


def quarter_from_url(url: str) -> str | None:
    match = _QUARTER_IN_URL.search(url)
    return match.group(1) if match else None


def parse_index(index: dict) -> IndexSnapshot:
    """Turn download.json into {quarter: [FileEntry, ...]} for drug events.
    Folders that are not a quarter (e.g. ``all_other``) are ignored."""
    event = index["results"]["drug"]["event"]
    snapshot = IndexSnapshot(export_date=str(event["export_date"]))
    for part in event["partitions"]:
        quarter = quarter_from_url(part["file"])
        if quarter is None:
            continue
        snapshot.quarters.setdefault(quarter, []).append(
            FileEntry(url=part["file"], size_mb=float(part["size_mb"]), records=int(part["records"]))
        )
    for quarter in snapshot.quarters:
        snapshot.quarters[quarter].sort(key=lambda f: f.url)
    return snapshot


def fetch_index(url: str | None = None, timeout: int = 60) -> IndexSnapshot:
    response = requests.get(url or settings.FDA_INDEX_URL, timeout=timeout)
    response.raise_for_status()
    return parse_index(response.json())
