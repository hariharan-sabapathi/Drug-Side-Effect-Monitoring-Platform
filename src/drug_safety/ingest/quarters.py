"""Decide which quarter a run should process (section 6.1 of the design).

Order:
1. the ``quarter`` param, if one was given              -> reason "param"
2. else the newest quarter in the window not published  -> reason "new"
3. else the oldest published quarter whose fingerprint
   in the index no longer matches its manifest          -> reason "changed"
4. else nothing to do                                   -> reason "none"
"""

from __future__ import annotations

import re

from drug_safety.common import settings
from drug_safety.ingest.fda_index import IndexSnapshot
from drug_safety.storage.manifests import fingerprints_match

_QUARTER = re.compile(r"^(\d{4})q([1-4])$")


def is_quarter(value: str | None) -> bool:
    return bool(value) and bool(_QUARTER.match(value))


def quarter_key(quarter: str) -> tuple[int, int]:
    match = _QUARTER.match(quarter)
    if not match:
        raise ValueError(f"not a quarter: {quarter!r} (expected e.g. 2025q2)")
    return int(match.group(1)), int(match.group(2))


def quarter_bounds(quarter: str) -> tuple[str, str]:
    """First and last day of a quarter as YYYYMMDD."""
    year, q = quarter_key(quarter)
    first_month = 3 * (q - 1) + 1
    last_day = {1: "0331", 2: "0630", 3: "0930", 4: "1231"}[q]
    return f"{year}{first_month:02d}01", f"{year}{last_day}"


def quarters_between(start: str, end: str) -> list[str]:
    """Inclusive list of quarters, e.g. 2025q4..2026q2."""
    (y, q), (ey, eq) = quarter_key(start), quarter_key(end)
    out = []
    while (y, q) <= (ey, eq):
        out.append(f"{y}q{q}")
        y, q = (y + 1, 1) if q == 4 else (y, q + 1)
    return out


def in_window(quarter: str, start_quarter: str | None = None) -> bool:
    return quarter_key(quarter) >= quarter_key(start_quarter or settings.START_QUARTER)


def newest_quarter(index: IndexSnapshot) -> str:
    return max(index.quarters, key=quarter_key)


def resolve_quarter(
    index: IndexSnapshot,
    published: dict[str, dict],
    param_quarter: str | None = None,
    start_quarter: str | None = None,
) -> dict:
    """Pick the quarter for this run. ``published`` maps quarter -> manifest."""
    start = start_quarter or settings.START_QUARTER

    def result(quarter: str | None, reason: str) -> dict:
        return {
            "quarter": quarter,
            "reason": reason,
            "fda_export_date": index.export_date,
            "source_fingerprint": index.fingerprint(quarter) if quarter else None,
            "published_fingerprint": (published.get(quarter) or {}).get("source_fingerprint")
            if quarter
            else None,
        }

    if param_quarter:
        if not is_quarter(param_quarter):
            raise ValueError(f"param quarter {param_quarter!r} is not like 2025q2")
        index.files(param_quarter)  # raises if FDA has no such quarter
        return result(param_quarter, "param")

    window = sorted((q for q in index.quarters if in_window(q, start)), key=quarter_key)

    unpublished = [q for q in window if q not in published]
    if unpublished:
        return result(unpublished[-1], "new")

    changed = [
        q
        for q in window
        if not fingerprints_match(index.fingerprint(q), published[q].get("source_fingerprint"))
    ]
    if changed:
        return result(changed[0], "changed")

    return result(None, "none")


def should_process(resolution: dict, force_reload: bool = False) -> bool:
    """The check_published short-circuit: False means skip the rest of the run."""
    if not resolution.get("quarter"):
        return False
    if resolution["reason"] in ("new", "changed") or force_reload:
        return True
    # A param quarter is processed if it is not published or FDA changed it.
    return not fingerprints_match(
        resolution.get("source_fingerprint"), resolution.get("published_fingerprint")
    )
