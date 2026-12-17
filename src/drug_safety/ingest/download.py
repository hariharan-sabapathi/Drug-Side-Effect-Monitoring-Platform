"""Download one quarter from openFDA and land it in the lake.

For every file of the quarter:
1. stream the zip to a temp folder and check that it opens (``testzip``);
2. stream the single big JSON object inside with ijson (``results.item``), so a
   1+ GB file is never loaded whole;
3. write one report per line to ``<name>.jsonl.gz``;
4. check the report count equals the file's ``records`` in the index;
5. upload the zip and the JSONL.gz to
   ``landing/drug_events/quarter=<q>/export=<fda_export_date>/{zip,jsonl}/``.

Landing is write-once. A rerun skips files already landed with the same sizes.
"""

from __future__ import annotations

import gzip
import json
import logging
import tempfile
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import ijson
import requests

from drug_safety.common import settings
from drug_safety.ingest.fda_index import FileEntry
from drug_safety.storage.lake import Lake, get_lake

log = logging.getLogger(__name__)


class IngestError(RuntimeError):
    pass


def landing_prefix(quarter: str, export_date: str) -> str:
    return f"{settings.LANDING_PREFIX}/quarter={quarter}/export={export_date}"


def jsonl_glob(quarter: str, export_date: str) -> str:
    return f"{landing_prefix(quarter, export_date)}/jsonl/*.jsonl.gz"


def download(url: str, dest: Path, retries: int | None = None) -> Path:
    """Stream a URL to a file, with retries and backoff."""
    retries = retries if retries is not None else settings.DOWNLOAD_RETRIES
    for attempt in range(1, retries + 1):
        try:
            with requests.get(url, stream=True, timeout=settings.HTTP_TIMEOUT_S) as resp:
                resp.raise_for_status()
                with open(dest, "wb") as out:
                    for chunk in resp.iter_content(chunk_size=1 << 20):
                        out.write(chunk)
            return dest
        except (requests.RequestException, OSError) as err:
            if attempt == retries:
                raise IngestError(f"download failed after {retries} tries: {url}: {err}") from err
            wait = 5 * 2 ** (attempt - 1)
            log.warning("download of %s failed (%s), retry in %ss", url, err, wait)
            time.sleep(wait)
    raise AssertionError("unreachable")


def check_zip(zip_path: Path) -> str:
    """Return the name of the single JSON member; fail if the zip is broken."""
    try:
        with zipfile.ZipFile(zip_path) as zf:
            bad = zf.testzip()
            if bad is not None:
                raise IngestError(f"{zip_path.name}: corrupt member {bad}")
            members = [n for n in zf.namelist() if n.endswith(".json")]
    except zipfile.BadZipFile as err:
        raise IngestError(f"{zip_path.name} is not a valid zip: {err}") from err
    if len(members) != 1:
        raise IngestError(f"{zip_path.name}: expected 1 JSON file, found {members}")
    return members[0]


def zip_to_jsonl_gz(zip_path: Path, out_path: Path) -> int:
    """Stream {"meta":..., "results":[...]} to one report per line. Returns the count."""
    member = check_zip(zip_path)
    count = 0
    with (
        zipfile.ZipFile(zip_path) as zf,
        zf.open(member) as src,
        gzip.open(out_path, "wt", encoding="utf-8", compresslevel=6) as dst,
    ):
        for report in ijson.items(src, "results.item", use_float=True):
            dst.write(json.dumps(report, separators=(",", ":"), ensure_ascii=False))
            dst.write("\n")
            count += 1
    return count


def _already_landed(lake: Lake, prefix: str, entry: FileEntry) -> int | None:
    """If this file was landed before (same sizes, right count), return its count."""
    log_entry = lake.read_json(f"{prefix}/_ingest_log/{entry.name}.json")
    if not log_entry or int(log_entry.get("records", -1)) != entry.records:
        return None
    if lake.size(f"{prefix}/zip/{entry.name}.json.zip") != log_entry.get("zip_bytes"):
        return None
    if lake.size(f"{prefix}/jsonl/{entry.name}.jsonl.gz") != log_entry.get("jsonl_bytes"):
        return None
    return int(log_entry["records"])


def ingest_file(entry: FileEntry, prefix: str, lake: Lake, workdir: Path) -> dict:
    landed = _already_landed(lake, prefix, entry)
    if landed is not None:
        log.info("skip %s: already landed (%d reports)", entry.name, landed)
        return {"file": entry.name, "records": landed, "skipped": True}

    zip_path = workdir / f"{entry.name}.json.zip"
    jsonl_path = workdir / f"{entry.name}.jsonl.gz"
    started = time.perf_counter()
    download(entry.url, zip_path)
    count = zip_to_jsonl_gz(zip_path, jsonl_path)
    if count != entry.records:
        raise IngestError(f"{entry.name}: {count} reports in the file, the index says {entry.records}")
    zip_bytes, jsonl_bytes = zip_path.stat().st_size, jsonl_path.stat().st_size
    lake.upload_file(zip_path, f"{prefix}/zip/{entry.name}.json.zip")
    lake.upload_file(jsonl_path, f"{prefix}/jsonl/{entry.name}.jsonl.gz")
    lake.write_json(
        f"{prefix}/_ingest_log/{entry.name}.json",
        {
            "url": entry.url,
            "records": count,
            "zip_bytes": zip_bytes,
            "jsonl_bytes": jsonl_bytes,
        },
    )
    zip_path.unlink(missing_ok=True)
    jsonl_path.unlink(missing_ok=True)
    log.info(
        "landed %s: %d reports, zip %.1f MB -> jsonl.gz %.1f MB in %.0fs",
        entry.name,
        count,
        zip_bytes / 1e6,
        jsonl_bytes / 1e6,
        time.perf_counter() - started,
    )
    return {"file": entry.name, "records": count, "skipped": False}


def ingest_quarter(
    quarter: str,
    files: list[FileEntry],
    export_date: str,
    lake: Lake | None = None,
    workers: int | None = None,
) -> dict:
    """Land every file of a quarter. Returns counts for XCom and the manifest."""
    lake = lake or get_lake()
    workers = workers or settings.INGEST_WORKERS
    prefix = landing_prefix(quarter, export_date)
    expected = sum(f.records for f in files)
    results = []
    with tempfile.TemporaryDirectory(prefix=f"ingest-{quarter}-") as tmp:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(ingest_file, f, prefix, lake, Path(tmp)) for f in files]
            for future in as_completed(futures):
                results.append(future.result())
    landed = sum(r["records"] for r in results)
    if landed != expected:
        raise IngestError(f"{quarter}: landed {landed} reports, index says {expected}")
    return {
        "quarter": quarter,
        "fda_export_date": export_date,
        "files": len(files),
        "files_downloaded": sum(1 for r in results if not r["skipped"]),
        "index_count": expected,
        "landing_count": landed,
        "landing_prefix": prefix,
    }
