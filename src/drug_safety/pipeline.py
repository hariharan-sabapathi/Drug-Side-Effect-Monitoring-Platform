"""Pipeline steps shared by the Airflow DAG and the local runner.

The DAG calls these functions from its Python tasks and runs the three Spark
jobs with spark-submit. The same steps can be run without Airflow:

    python -m drug_safety.pipeline --quarter 2025q2            # one quarter
    python -m drug_safety.pipeline                              # what a weekly run would do
    python -m drug_safety.pipeline --quarter 2025q2 --force-reload
"""

from __future__ import annotations

import argparse
import logging
from datetime import UTC, datetime

from drug_safety.common import settings
from drug_safety.ingest import download, fda_index, quarters
from drug_safety.storage import manifests
from drug_safety.storage.lake import Lake, get_lake

log = logging.getLogger("pipeline")


class PublishError(RuntimeError):
    pass


def new_run_id(when: datetime | None = None) -> str:
    return (when or datetime.now(UTC)).strftime("%Y%m%dT%H%M%S")


# --------------------------------------------------------------- task 1
def resolve(
    param_quarter: str | None,
    run_id: str,
    index: fda_index.IndexSnapshot | None = None,
    lake: Lake | None = None,
) -> dict:
    lake = lake or get_lake()
    index = index or fda_index.fetch_index()
    resolution = quarters.resolve_quarter(index, manifests.list_published(lake), param_quarter or None)
    resolution["run_id"] = run_id
    log.info("resolved: %s", resolution)
    return resolution


# --------------------------------------------------------------- task 2
def check_published(resolution: dict, force_reload: bool) -> bool:
    proceed = quarters.should_process(resolution, force_reload)
    log.info(
        "quarter=%s reason=%s force_reload=%s -> %s",
        resolution.get("quarter"),
        resolution.get("reason"),
        force_reload,
        "process" if proceed else "skip (published and unchanged)",
    )
    return proceed


# --------------------------------------------------------------- task 3
def ingest(
    resolution: dict,
    index: fda_index.IndexSnapshot | None = None,
    lake: Lake | None = None,
    max_files: int | None = None,
) -> dict:
    lake = lake or get_lake()
    index = index or fda_index.fetch_index()
    quarter = resolution["quarter"]
    if index.export_date != resolution["fda_export_date"]:
        # FDA published a new export between resolve and ingest: use the new one.
        log.warning(
            "FDA export changed during the run: %s -> %s", resolution["fda_export_date"], index.export_date
        )
    files = index.files(quarter)
    if max_files:
        log.warning("SAMPLE MODE: only the first %d of %d files", max_files, len(files))
        files = files[:max_files]
    result = download.ingest_quarter(quarter, files, index.export_date, lake)
    result["source_fingerprint"] = fda_index.fingerprint(files)
    result["sample"] = bool(max_files)
    manifests.write_run_stats(quarter, resolution["run_id"], "ingest", result, lake)
    return result


# --------------------------------------------------------------- task 7
def record_state(resolution: dict, ingest_result: dict, lake: Lake | None = None) -> dict:
    """Publish: verify the counts chain, then write the manifest (the switch)."""
    lake = lake or get_lake()
    quarter, run_id = resolution["quarter"], resolution["run_id"]
    stats = manifests.read_run_stats(quarter, run_id, lake)
    for job in ("bronze", "silver", "gold"):
        if job not in stats:
            raise PublishError(f"{job} stats missing for {quarter}/{run_id}: job did not finish")
    bronze, silver, gold = stats["bronze"], stats["silver"], stats["gold"]

    index_count = ingest_result["index_count"]
    problems = []
    if not (index_count == ingest_result["landing_count"] == bronze["rows_read"]):
        problems.append(
            f"index={index_count} landing={ingest_result['landing_count']} bronze={bronze['rows_read']}"
        )
    if silver["silver_reports"] != bronze["bronze_rows"] - silver["older_versions_removed"]:
        problems.append("silver != bronze - older versions")
    if problems:
        raise PublishError("count chain broken: " + "; ".join(problems))

    previous = manifests.read_manifest(quarter, lake)
    manifest = {
        "quarter": quarter,
        "run_id": run_id,
        "fda_export_date": ingest_result["fda_export_date"],
        "source_fingerprint": ingest_result["source_fingerprint"],
        "row_counts": {
            "index": index_count,
            "landing": ingest_result["landing_count"],
            "bronze": bronze["bronze_rows"],
            "corrupt": bronze["corrupt_rows"],
            "silver_reports": silver["silver_reports"],
            "silver_drugs": silver["silver_drugs"],
            "silver_reactions": silver["silver_reactions"],
            **{k.removeprefix("gold_"): v for k, v in gold["row_counts"].items()},
        },
        "older_versions_removed": silver["older_versions_removed"],
        "drug_name_sources": silver["drug_name_sources"],
        "signal_window": gold["signal_window"],
        "reason": resolution["reason"],
        "sample": ingest_result.get("sample", False),
        "seconds": {
            "bronze": bronze["seconds"],
            "silver": silver["seconds"],
            "gold": gold["seconds"],
        },
        "checks": "passed",
        "published_at": manifests.utc_now_iso(),
    }
    manifests.write_manifest(manifest, lake)  # <- the switch
    log.info("published %s run %s", quarter, run_id)

    if previous and not manifests.fingerprints_match(
        previous.get("source_fingerprint"), manifest["source_fingerprint"]
    ):
        change = {
            "quarter": quarter,
            "detected_at": manifest["published_at"],
            "reason": resolution["reason"],
            "old_fingerprint": previous.get("source_fingerprint"),
            "new_fingerprint": manifest["source_fingerprint"],
            "report_change": manifest["source_fingerprint"]["records"]
            - int(previous["source_fingerprint"]["records"]),
            "old_export_date": previous.get("fda_export_date"),
            "new_export_date": manifest["fda_export_date"],
            "old_run_id": previous.get("run_id"),
            "new_run_id": run_id,
        }
        manifests.append_change(change, lake)
        log.info("logged FDA change: %s", change)

    try:
        manifests.cleanup_old_runs(quarter, run_id, settings.KEEP_RUNS, lake)
    except Exception:  # cleanup is optional; never fail a good publish on it
        log.exception("cleanup of old run folders failed (ignored)")
    return manifest


# ---------------------------------------------------------- local runner
def run_local(
    param_quarter: str | None,
    force_reload: bool = False,
    max_files: int | None = None,
    min_reports: int | None = None,
    explain_out: str | None = None,
    index: fda_index.IndexSnapshot | None = None,
    lake: Lake | None = None,
    run_id: str | None = None,
) -> dict | None:
    """All 7 steps in one process, without Airflow (Spark jobs run in-process)."""
    from drug_safety.spark import bronze_job, gold_job, silver_job

    lake = lake or get_lake()
    index = index or fda_index.fetch_index()
    run_id = run_id or new_run_id()
    resolution = resolve(param_quarter, run_id, index, lake)
    if not check_published(resolution, force_reload):
        return None
    landed = ingest(resolution, index, lake, max_files)
    common = ["--quarter", resolution["quarter"], "--run-id", run_id, "--lake", lake.root]
    bronze_job.run(
        common
        + ["--export-date", landed["fda_export_date"], "--expected-count", str(landed["landing_count"])]
    )
    silver_args = common + (["--min-reports", str(min_reports)] if min_reports is not None else [])
    silver_job.run(silver_args)
    gold_job.run(common + (["--explain-out", explain_out] if explain_out else []))
    return record_state(resolution, landed, lake)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the pipeline once, without Airflow.")
    parser.add_argument("--quarter", default=None, help="e.g. 2025q2; default: what a weekly run picks")
    parser.add_argument("--force-reload", action="store_true")
    parser.add_argument(
        "--max-files",
        type=int,
        default=None,
        help="DEV ONLY: land only the first N files (use a separate LAKE_URI)",
    )
    parser.add_argument(
        "--min-reports",
        type=int,
        default=None,
        help="override the silver minimum report check (needed with --max-files)",
    )
    parser.add_argument("--explain-out", default=None, help="save the reaction_signals plan")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    manifest = run_local(args.quarter, args.force_reload, args.max_files, args.min_reports, args.explain_out)
    print(
        "skipped: nothing to do"
        if manifest is None
        else f"published {manifest['quarter']} run {manifest['run_id']}"
    )


if __name__ == "__main__":
    main()
