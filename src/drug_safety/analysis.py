"""Key Findings: run sql/analysis.sql with Spark SQL over the published gold
tables, write docs/findings.md and the README charts in docs/charts/.

    python -m drug_safety.analysis                 # uses LAKE_URI / BUCKET_NAME
    python -m drug_safety.analysis --lake ./lake --out docs
"""

from __future__ import annotations

import argparse
import logging
import re
from functools import reduce
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from drug_safety.spark.session import build_spark
from drug_safety.storage import manifests
from drug_safety.storage.lake import Lake, get_lake

log = logging.getLogger("analysis")
ROOT = Path(__file__).resolve().parents[2]
PER_QUARTER = ["drug_safety_summary", "drug_top_reactions", "manufacturer_summary", "quarterly_overview"]

# Chart style (static PNG, one series per chart -> one hue, no legend)
BLUE, INK, INK_2, GRID = "#257de0", "#191919", "#666666", "#e6e6e6"


def register_views(spark: SparkSession, lake: Lake) -> list[str]:
    """Temp views over the PUBLISHED runs only (never an unpublished run folder)."""
    published = manifests.list_published(lake)
    if not published:
        raise LookupError("nothing is published yet: run the pipeline first")
    for table in PER_QUARTER:
        frames = [spark.read.parquet(manifests.published_path(f"gold_{table}", q, lake)) for q in published]
        reduce(DataFrame.unionByName, frames).createOrReplaceTempView(table)
    spark.read.parquet(manifests.latest_signals_path(lake)).createOrReplaceTempView("reaction_signals")
    return list(published)


def parse_queries(sql_text: str) -> list[dict]:
    """Split analysis.sql on '-- name:' markers."""
    queries = []
    for block in re.split(r"(?m)^-- name:\s*", sql_text)[1:]:
        name, _, rest = block.partition("\n")
        title = re.search(r"(?m)^-- title:\s*(.+)$", rest)
        body = "\n".join(ln for ln in rest.splitlines() if not ln.strip().startswith("--"))
        queries.append(
            {
                "name": name.strip(),
                "title": title.group(1) if title else name,
                "sql": body.strip().rstrip(";"),
            }
        )
    return queries


def to_markdown(pdf) -> str:
    cols = list(pdf.columns)
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    for row in pdf.itertuples(index=False):
        cells = [
            f"{v:,}" if isinstance(v, int) else (f"{v:g}" if isinstance(v, float) else str(v)) for v in row
        ]
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


# ------------------------------------------------------------------ charts
def _barh(ax, labels, values, fmt):
    labels, values = list(labels)[::-1], list(values)[::-1]
    bars = ax.barh(labels, values, color=BLUE, height=0.6, edgecolor="white", linewidth=2)
    for bar, v in zip(bars, values, strict=True):
        ax.text(
            bar.get_width(),
            bar.get_y() + bar.get_height() / 2,
            " " + fmt(v),
            va="center",
            ha="left",
            fontsize=9,
            color=INK,
        )
    ax.spines[["top", "right", "left"]].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.tick_params(axis="y", length=0, labelsize=9, colors=INK)
    ax.tick_params(axis="x", colors=INK_2, labelsize=8)
    ax.xaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.margins(x=0.15)


def _save(fig, ax, title, subtitle, path):
    ax.set_title(title, loc="left", fontsize=12, fontweight="bold", color=INK, pad=22)
    ax.text(0, 1.02, subtitle, transform=ax.transAxes, fontsize=9, color=INK_2)
    fig.tight_layout()
    fig.savefig(path, dpi=160)
    log.info("chart %s", path)


def make_charts(results: dict, out_dir: Path, quarters: list[str]) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    out_dir.mkdir(parents=True, exist_ok=True)
    span = f"{quarters[0]}–{quarters[-1]}" if len(quarters) > 1 else quarters[0]

    q1 = results["q1_most_serious_drugs"].head(12)
    fig, ax = plt.subplots(figsize=(9, 5.2))
    _barh(ax, q1["drug_name"].str.slice(0, 38), q1["serious_reports"], lambda v: f"{v:,.0f}")
    _save(
        fig,
        ax,
        "Drugs with the most serious reports",
        f"Serious reports where the drug is a suspect drug · {span} · FAERS (openFDA)",
        out_dir / "most_serious_drugs.png",
    )
    plt.close(fig)

    q1s = q1.sort_values("serious_share", ascending=False)
    fig, ax = plt.subplots(figsize=(9, 5.2))
    _barh(ax, q1s["drug_name"].str.slice(0, 38), q1s["serious_share"] * 100, lambda v: f"{v:.0f}%")
    ax.set_xlim(0, 115)
    _save(
        fig,
        ax,
        "Serious share for the same drugs",
        f"Serious reports ÷ all reports for the drug · {span}",
        out_dir / "serious_share.png",
    )
    plt.close(fig)

    q3 = results["q3_strongest_signals"].head(12)
    labels = q3["drug_name"].str.slice(0, 26) + " · " + q3["reaction_term"].str.slice(0, 40)
    fig, ax = plt.subplots(figsize=(10, 5.2))
    _barh(ax, labels, q3["signal_ratio_lower_95"], lambda v: f"{v:,.0f}×")
    _save(
        fig,
        ax,
        "Reactions reported far more often than expected",
        "Signal ratio (PRR), lower 95% bound · ≥ 20 reports",
        out_dir / "strongest_signals.png",
    )
    plt.close(fig)

    q4 = results["q4_who_reports"].iloc[-1]
    who = [
        ("Consumer", "consumer"),
        ("Doctor", "doctor"),
        ("Other health prof.", "other_health_professional"),
        ("Pharmacist", "pharmacist"),
        ("Lawyer", "lawyer"),
        ("Unknown", "unknown"),
    ]
    fig, ax = plt.subplots(figsize=(9, 3.6))
    _barh(ax, [w[0] for w in who], [q4[f"share_{k}"] * 100 for _, k in who], lambda v: f"{v:.1f}%")
    _save(
        fig,
        ax,
        "Who reports side effects",
        f"Share of reports by reporter type · {q4['quarter']}",
        out_dir / "who_reports.png",
    )
    plt.close(fig)

    q5 = results["q5_trend"].head(12)
    if len(q5):
        fig, ax = plt.subplots(figsize=(9, 5.2))
        _barh(ax, q5["drug_name"].str.slice(0, 38), q5["growth"], lambda v: f"+{v:,.0f}")
        _save(
            fig,
            ax,
            "Fastest-growing report counts",
            f"Reports in {q5['last_q'].iloc[0]} minus reports in {q5['first_q'].iloc[0]}",
            out_dir / "trend.png",
        )
        plt.close(fig)


def run(lake_root: str | None, out: str, charts: bool = True) -> dict:
    lake = get_lake(lake_root)
    spark = build_spark("analysis", lake_root=lake.root)
    quarters = register_views(spark, lake)
    sql_text = (ROOT / "sql" / "analysis.sql").read_text()
    results, md = (
        {},
        [
            "# Key Findings (generated)",
            "",
            f"Published quarters: {', '.join(quarters)}. Generated by `python -m drug_safety.analysis` "
            "from `sql/analysis.sql`. Counts are suspect-drug reports; a report does not prove "
            "the drug caused the reaction.",
        ],
    )
    for q in parse_queries(sql_text):
        pdf = spark.sql(q["sql"]).toPandas()
        results[q["name"]] = pdf
        md += ["", f"## {q['title']}", "", f"`{q['name']}`", "", to_markdown(pdf)]
        log.info("%s: %d rows", q["name"], len(pdf))
    out_dir = Path(out)
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "findings.md").write_text("\n".join(md) + "\n")
    if charts:
        make_charts(results, out_dir / "charts", quarters)
    return results


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--lake", default=None)
    p.add_argument("--out", default=str(ROOT / "docs"))
    p.add_argument("--no-charts", action="store_true")
    a = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    run(a.lake, a.out, not a.no_charts)


if __name__ == "__main__":
    main()
