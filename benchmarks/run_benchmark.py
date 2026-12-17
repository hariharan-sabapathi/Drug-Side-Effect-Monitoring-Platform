"""pandas vs PySpark: the same work on growing inputs.

Work (both engines): read the landing JSON Lines (.jsonl.gz), keep the latest
version of each report, flatten the drug list, keep suspect drugs, normalize the
drug name, and compute drug_safety_summary (reports, serious reports, deaths,
hospitalizations per drug).

Each measurement runs in a fresh subprocess, so:
- time includes start-up (Python imports for pandas, JVM + SparkSession for Spark);
- pandas peak memory is the child's max RSS (and it can be capped with
  --pandas-mem-gb: when pandas hits the cap it is reported as out of memory).

Usage (files come from the landing folder of a published quarter):

    python benchmarks/run_benchmark.py --landing ./lake/landing/drug_events \
        --sizes 1f 5f 1q 4q --runs 3 --pandas-mem-gb 12

Sizes: Nf = first N files of the newest quarter, 1q = newest quarter, 4q = 4 newest.
Writes benchmarks/results.md and benchmarks/results.json.
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import platform
import resource
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
SUMMARY_COLS = ["drug_name", "reports", "serious_reports", "deaths", "hospitalizations"]


# =========================================================== pandas engine
def pandas_summary(files: list[str]):
    import pandas as pd

    frames = [pd.read_json(f, lines=True, compression="gzip", dtype=False) for f in files]
    df = pd.concat(frames, ignore_index=True)
    del frames
    # latest version of each report
    df["_v"] = pd.to_numeric(df["safetyreportversion"], errors="coerce")
    df = df.sort_values(["safetyreportid", "_v", "receiptdate"], ascending=[True, False, False])
    df = df.drop_duplicates("safetyreportid", keep="first")
    reports = pd.DataFrame(
        {
            "safetyreportid": df["safetyreportid"].astype(str),
            "is_serious": df["serious"].astype(str).eq("1"),
            "is_death": df.get("seriousnessdeath", pd.Series(index=df.index)).astype(str).eq("1"),
            "is_hosp": df.get("seriousnesshospitalization", pd.Series(index=df.index)).astype(str).eq("1"),
            "drug": df["patient"].map(lambda p: p.get("drug") if isinstance(p, dict) else None),
        }
    )
    del df
    drugs = reports[["safetyreportid", "drug"]].explode("drug").dropna(subset=["drug"])
    flat = pd.json_normalize(drugs["drug"].tolist())
    flat["safetyreportid"] = drugs["safetyreportid"].to_numpy()
    flat = flat[flat["drugcharacterization"].astype(str) == "1"]

    sys.path.insert(0, str(ROOT / "src"))
    from drug_safety.common import settings

    def norm(s):
        # Same as Spark: collapse Java-\s whitespace, trim, upper-case, blank -> NA
        s = s.astype("string").str.replace(r"[ \t\n\x0b\f\r]+", " ", regex=True)
        return s.str.strip(" ").str.upper().replace("", pd.NA)

    generic = flat.get("openfda.generic_name", pd.Series(index=flat.index, dtype=object)).map(
        lambda x: x[0] if isinstance(x, list) and x else None
    )
    substance = flat.get("activesubstance.activesubstancename", pd.Series(index=flat.index, dtype=object))
    flat["drug_name"] = norm(generic).fillna(norm(substance)).fillna(norm(flat["medicinalproduct"]))
    flat["drug_name"] = flat["drug_name"].replace(settings.DRUG_NAME_ALIASES)
    sd = flat[["safetyreportid", "drug_name"]].dropna().drop_duplicates()
    sd = sd.merge(reports[["safetyreportid", "is_serious", "is_death", "is_hosp"]], on="safetyreportid")
    out = sd.groupby("drug_name").agg(
        reports=("safetyreportid", "nunique"),
        serious_reports=("is_serious", "sum"),
        deaths=("is_death", "sum"),
        hospitalizations=("is_hosp", "sum"),
    )
    return out.reset_index()[SUMMARY_COLS]


# ============================================================ spark engine
def spark_summary(files: list[str], driver_memory: str):
    sys.path.insert(0, str(ROOT / "src"))
    from pyspark.sql import SparkSession

    from drug_safety.spark import gold, transforms
    from drug_safety.spark.schemas import REPORT_SCHEMA

    spark = (
        SparkSession.builder.master("local[*]")
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    from pyspark.sql import functions as F

    raw = spark.read.schema(REPORT_SCHEMA).json(files).withColumn("source_file", F.input_file_name())
    bronze = transforms.standardize_bronze(raw, "bench", "bench")
    latest = transforms.latest_versions(bronze)
    summary = gold.drug_safety_summary(
        transforms.build_reports(latest), transforms.build_report_drugs(latest)
    )
    rows = summary.select(*SUMMARY_COLS).toPandas()
    spark.stop()
    return rows


# ========================================================== child process
def child(engine: str, files_json: str, out_path: str, driver_memory: str, mem_gb: float) -> None:
    files = json.loads(files_json)
    if engine == "pandas" and mem_gb > 0:
        limit = int(mem_gb * 1024**3)
        resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
    start = time.perf_counter()
    try:
        df = pandas_summary(files) if engine == "pandas" else spark_summary(files, driver_memory)
        status = "ok"
    except MemoryError:
        df, status = None, "out of memory"
    seconds = time.perf_counter() - start
    if df is not None:
        df.sort_values("drug_name").to_csv(out_path, index=False)
    peak_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    print(json.dumps({"status": status, "seconds": seconds, "peak_mb": peak_mb}))


def measure(engine, files, driver_memory, mem_gb, out_csv, timeout) -> dict:
    cmd = [
        sys.executable,
        __file__,
        "--child",
        engine,
        "--files-json",
        json.dumps(files),
        "--out",
        out_csv,
        "--driver-memory",
        driver_memory,
        "--pandas-mem-gb",
        str(mem_gb),
    ]
    start = time.perf_counter()
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return {"status": f"timeout > {timeout}s", "seconds": None, "peak_mb": None}
    wall = time.perf_counter() - start
    last = [ln for ln in proc.stdout.splitlines() if ln.startswith("{")]
    if proc.returncode != 0 or not last:
        oom = "MemoryError" in proc.stderr or proc.returncode in (-9, 137)
        return {
            "status": "out of memory" if oom else f"failed ({proc.returncode})",
            "seconds": None,
            "peak_mb": None,
            "stderr": proc.stderr[-2000:],
        }
    result = json.loads(last[-1])
    result["wall_seconds"] = wall  # includes interpreter / JVM start-up
    return result


def compare(a_csv: str, b_csv: str) -> str:
    import pandas as pd

    a = pd.read_csv(a_csv).sort_values("drug_name").reset_index(drop=True)
    b = pd.read_csv(b_csv).sort_values("drug_name").reset_index(drop=True)
    if len(a) != len(b):
        only = sorted(set(a["drug_name"]) ^ set(b["drug_name"]))[:5]
        return f"no ({len(a)} vs {len(b)} drugs; e.g. {only})"
    diff = (a[SUMMARY_COLS] != b[SUMMARY_COLS]).any(axis=1).sum()
    return "yes (row by row)" if diff == 0 else f"no ({diff} rows differ)"


# ================================================================== driver
def pick_files(landing: str, size: str) -> list[str]:
    quarters = sorted(glob.glob(os.path.join(landing, "quarter=*")))

    def qfiles(qdir):
        exports = sorted(glob.glob(os.path.join(qdir, "export=*")))
        return sorted(glob.glob(os.path.join(exports[-1], "jsonl", "*.jsonl.gz"))) if exports else []

    if size.endswith("f"):
        return qfiles(quarters[-1])[: int(size[:-1])]
    n = int(size[:-1])
    if len(quarters) < n:
        return []
    return [f for q in quarters[-n:] for f in qfiles(q)]


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--landing", default=str(ROOT / "lake" / "landing" / "drug_events"))
    p.add_argument("--sizes", nargs="+", default=["1f", "5f", "1q", "4q"])
    p.add_argument("--runs", type=int, default=3)
    p.add_argument(
        "--runs-quarters",
        type=int,
        default=None,
        help="runs for quarter-sized inputs (1q, 4q); default = --runs",
    )
    p.add_argument("--driver-memory", default="6g")
    p.add_argument("--pandas-mem-gb", type=float, default=12.0)
    p.add_argument("--timeout", type=int, default=3600)
    p.add_argument("--child"), p.add_argument("--files-json"), p.add_argument("--out")
    args = p.parse_args()
    if args.child:
        child(args.child, args.files_json, args.out, args.driver_memory, args.pandas_mem_gb)
        return

    results = []
    tmp = tempfile.mkdtemp(prefix="bench-")
    for size in args.sizes:
        files = pick_files(args.landing, size)
        if not files:
            print(f"[{size}] no input (land that many quarters first) - skipped")
            continue
        gz_gb = sum(os.path.getsize(f) for f in files) / 1e9
        reports = sum(1 for f in files for _ in __import__("gzip").open(f, "rt"))
        row = {"size": size, "files": len(files), "reports": reports, "gz_gb": round(gz_gb, 2)}
        for engine in ("pandas", "spark"):
            runs = []
            n_runs = args.runs_quarters if (size.endswith("q") and args.runs_quarters) else args.runs
            row["runs_planned"] = n_runs
            for i in range(n_runs):
                out_csv = os.path.join(tmp, f"{size}-{engine}.csv")
                r = measure(engine, files, args.driver_memory, args.pandas_mem_gb, out_csv, args.timeout)
                print(f"[{size}] {engine} run {i + 1}: {r.get('status')} {r.get('wall_seconds')}")
                runs.append(r)
                if r["status"] != "ok":
                    break  # out of memory / failure: don't repeat
            ok = [r for r in runs if r["status"] == "ok"]
            row[engine] = {
                "status": runs[-1]["status"] if not ok else "ok",
                "median_wall_s": round(statistics.median(r["wall_seconds"] for r in ok), 1) if ok else None,
                "median_work_s": round(statistics.median(r["seconds"] for r in ok), 1) if ok else None,
                "peak_mb": round(max(r["peak_mb"] for r in ok)) if ok else None,
                "runs": len(ok),
            }
        if row["pandas"]["status"] == "ok" and row["spark"]["status"] == "ok":
            row["same_result"] = compare(
                os.path.join(tmp, f"{size}-pandas.csv"), os.path.join(tmp, f"{size}-spark.csv")
            )
        else:
            row["same_result"] = "n/a (pandas did not finish)"
        results.append(row)
        print(json.dumps(row))

    meta = {
        "cpus": os.cpu_count(),
        "python": platform.python_version(),
        "driver_memory": args.driver_memory,
        "pandas_mem_cap_gb": args.pandas_mem_gb,
        "runs": args.runs,
        "platform": platform.platform(),
    }
    (HERE / "results.json").write_text(json.dumps({"meta": meta, "results": results}, indent=2))
    write_markdown(meta, results)


def write_markdown(meta: dict, results: list[dict]) -> None:
    def fmt(e):
        if e["status"] != "ok":
            return e["status"], "-"
        return f"{e['median_wall_s']} s", f"{e['peak_mb']:,} MB"

    lines = [
        "# pandas vs PySpark benchmark",
        "",
        "Same work in both engines: read the landing JSON Lines, keep the latest version of each",
        "report, flatten the drug list, keep suspect drugs, normalize names, and compute",
        "`drug_safety_summary`. Time is the median wall-clock time of the runs shown, "
        "each in a fresh process (start-up included).",
        "",
        f"Machine: {meta['cpus']} CPUs, Python {meta['python']}. Spark: `local[*]`, driver memory "
        f"{meta['driver_memory']}. pandas memory cap: {meta['pandas_mem_cap_gb']} GB "
        "(address-space limit; hitting it = out of memory).",
        "",
        "| Input | Files | Reports | Size (.jsonl.gz) | Runs | pandas time | pandas peak RAM | "
        "Spark time | Spark memory | Same result? |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for r in results:
        pt, pm = fmt(r["pandas"])
        st, _ = fmt(r["spark"])
        spark_mem = f"driver {meta['driver_memory']} (fixed)"
        lines.append(
            f"| {r['size']} | {r['files']} | {r['reports']:,} | {r['gz_gb']} GB | {r['runs_planned']} | "
            f"{pt} | {pm} | "
            f"{st} | {spark_mem} | {r['same_result']} |"
        )
    lines += [
        "",
        "Spark memory is the fixed driver heap: Spark streams the input through ~30 parallel",
        "tasks and spills to disk when needed, so its memory does not grow with the input.",
        "pandas has to hold every report as Python objects before it can flatten them.",
    ]
    (HERE / "results.md").write_text("\n".join(lines) + "\n")
    print((HERE / "results.md").read_text())


if __name__ == "__main__":
    main()
