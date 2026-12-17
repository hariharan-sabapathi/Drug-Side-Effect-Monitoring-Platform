"""Run manifests: the "published" pointer for each quarter.

Every job writes into its own ``run_id`` folder. Nobody reads a run folder until
``record_state`` writes ``_manifests/drug_events/<quarter>.json`` naming it.
Writing that one small JSON object is the switch from the old run to the new one.
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime

from drug_safety.common import settings
from drug_safety.storage.lake import Lake, get_lake

log = logging.getLogger(__name__)


# ---------------------------------------------------------------- layout
def table_key(table: str, quarter: str, run_id: str) -> str:
    """Key of one run folder of a table, e.g. silver/reports/quarter=2025q2/run_id=..."""
    return f"{settings.TABLES[table]}/quarter={quarter}/run_id={run_id}"


def manifest_key(quarter: str) -> str:
    return f"{settings.MANIFEST_PREFIX}/{quarter}.json"


def run_stats_key(quarter: str, run_id: str, job: str) -> str:
    return f"{settings.RUN_STATS_PREFIX}/{quarter}/{run_id}/{job}.json"


# ------------------------------------------------------------- manifests
def read_manifest(quarter: str, lake: Lake | None = None) -> dict | None:
    return (lake or get_lake()).read_json(manifest_key(quarter))


def write_manifest(manifest: dict, lake: Lake | None = None) -> None:
    required = {"quarter", "run_id", "fda_export_date", "source_fingerprint", "row_counts"}
    missing = required - manifest.keys()
    if missing:
        raise ValueError(f"manifest is missing {sorted(missing)}")
    (lake or get_lake()).write_json(manifest_key(manifest["quarter"]), manifest)


def list_published(lake: Lake | None = None) -> dict[str, dict]:
    """All published quarters -> manifest."""
    lake = lake or get_lake()
    out: dict[str, dict] = {}
    for key in lake.list_keys(settings.MANIFEST_PREFIX + "/"):
        name = key.rsplit("/", 1)[-1]
        if "/runs/" in key or not name.endswith(".json"):
            continue
        manifest = lake.read_json(key)
        if manifest and manifest.get("checks") == "passed":
            out[manifest["quarter"]] = manifest
    return dict(sorted(out.items()))


def published_path(table: str, quarter: str, lake: Lake | None = None) -> str:
    """Spark path of the published run of ``table`` for ``quarter``.

    This is the ONE way readers (gold job, Spark SQL, benchmark) find data.
    """
    lake = lake or get_lake()
    manifest = read_manifest(quarter, lake)
    if not manifest:
        raise LookupError(f"quarter {quarter} is not published")
    return lake.spark_path(table_key(table, quarter, manifest["run_id"]))


def latest_signals_path(lake: Lake | None = None) -> str:
    """``reaction_signals`` covers several quarters and is rebuilt by every run.
    The current version is the one written by the most recently published run."""
    lake = lake or get_lake()
    published = list_published(lake)
    if not published:
        raise LookupError("nothing is published yet")
    newest = max(published.values(), key=lambda m: m.get("published_at", ""))
    return lake.spark_path(table_key("gold_reaction_signals", newest["quarter"], newest["run_id"]))


# ------------------------------------------------------------- run stats
def write_run_stats(quarter: str, run_id: str, job: str, stats: dict, lake: Lake | None = None) -> None:
    (lake or get_lake()).write_json(run_stats_key(quarter, run_id, job), stats)


def read_run_stats(quarter: str, run_id: str, lake: Lake | None = None) -> dict[str, dict]:
    lake = lake or get_lake()
    out = {}
    for job in ("ingest", "bronze", "silver", "gold"):
        data = lake.read_json(run_stats_key(quarter, run_id, job))
        if data is not None:
            out[job] = data
    return out


# --------------------------------------------------------- fingerprints
def fingerprints_match(a: dict | None, b: dict | None) -> bool:
    if not a or not b:
        return False
    return (
        int(a["files"]) == int(b["files"])
        and int(a["records"]) == int(b["records"])
        and abs(float(a["size_mb"]) - float(b["size_mb"])) < 0.01
    )


def append_change(record: dict, lake: Lake | None = None) -> None:
    (lake or get_lake()).append_line(settings.CHANGES_LOG_KEY, json.dumps(record, sort_keys=True))


def utc_now_iso() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


# --------------------------------------------------------------- cleanup
def cleanup_old_runs(
    quarter: str, published_run_id: str, keep: int | None = None, lake: Lake | None = None
) -> list[str]:
    """Delete run folders older than the newest ``keep`` runs (never the published one).
    run_ids are timestamps (YYYYMMDDTHHMMSS), so sorting them sorts by time."""
    lake = lake or get_lake()
    keep = keep or settings.KEEP_RUNS
    deleted: list[str] = []
    for table in settings.TABLES:
        base = f"{settings.TABLES[table]}/quarter={quarter}"
        runs = sorted(
            (d.split("=", 1)[1] for d in lake.list_dirs(base) if d.startswith("run_id=")),
            reverse=True,
        )
        for run_id in runs[keep:]:
            if run_id == published_run_id:
                continue
            key = f"{base}/run_id={run_id}"
            lake.delete_prefix(key)
            deleted.append(key)
    if deleted:
        log.info("Deleted %d old run folders for %s", len(deleted), quarter)
    return deleted
