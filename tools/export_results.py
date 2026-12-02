"""Export the platform's results to small files in the repo (FR-RS1, ADR-018).

The lake and the warehouse are disposable (zero resting footprint): what lasts is in
docs/results/, committed and used by the README, the benchmark report and the site.

    make export-results          # ClickHouse must be running (make up PROFILES=olap)

Writes, sorted so reruns give clean diffs:
  reconciliation.csv     latest row per (month, stage): source, bronze, silver, clickhouse...
  pipeline_runs.csv      every job run: rows in/out, quarantined, duration, shuffle, spill
  benchmark_results.csv  BM-1..BM-6 measurements
  dq_results.csv         data-quality check outcomes
  warehouse_months.csv   games per month in core.fct_games
  measure/<month>.json   `make measure` summaries (peak memory, disk, OOM kills)
  summary.json           headline numbers derived from the files above

Never shrinks: a table that would be written with fewer rows than the committed file (an
empty or rebuilt stack) is kept as it is, unless --force.
"""

import argparse
import csv
import io
import json
import os
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

OUT = Path("docs/results")
EXPORTS = {
    "reconciliation.csv": (
        "SELECT month, stage, expected, actual, quarantined, reconciled, checked_at "
        "FROM ops.reconciliation FINAL ORDER BY month, stage"
    ),
    "pipeline_runs.csv": "SELECT * FROM ops.pipeline_runs ORDER BY started_at, job, run_id",
    "benchmark_results.csv": (
        "SELECT * FROM ops.benchmark_results ORDER BY measured_at, experiment, variant, stage"
    ),
    "dq_results.csv": "SELECT * FROM ops.dq_results ORDER BY checked_at, check_id, month",
    "warehouse_months.csv": (
        "SELECT month, count() AS games FROM core.fct_games FINAL GROUP BY month ORDER BY month"
    ),
}
SUMMARY_JOBS = ("bronze", "silver", "annotations")

Query = Callable[[str], str]


def rows_in(text: str) -> int:
    """Data rows in a CSVWithNames text (header excluded)."""
    return max(0, len(list(csv.reader(io.StringIO(text)))) - 1)


def write_if_not_smaller(path: Path, text: str, force: bool) -> str:
    """Write unless it would replace a file holding more rows; returns what happened."""
    new = rows_in(text)
    if path.exists() and not force:
        old = rows_in(path.read_text())
        if new < old:
            return f"kept ({old} rows; the stack has only {new})"
    path.write_text(text)
    return f"{new} rows"


def read_csv(path: Path) -> list[dict[str, str]]:
    if not path.exists():
        return []
    return list(csv.DictReader(io.StringIO(path.read_text())))


def summarize(
    recon: list[dict[str, str]], runs: list[dict[str, str]], warehouse: list[dict[str, str]]
) -> dict[str, Any]:
    """Headline numbers: what reconciled, how many games, how fast each job ran."""
    by_month: dict[str, dict[str, dict[str, str]]] = {}
    for r in recon:
        by_month.setdefault(r["month"], {})[r["stage"]] = r

    def ok(month: str, stage: str) -> bool:
        return by_month.get(month, {}).get(stage, {}).get("reconciled") in ("true", "1")

    reconciled = sorted(
        m for m in by_month if all(ok(m, s) for s in ("source", "bronze", "silver"))
    )
    in_warehouse = {w["month"]: int(w["games"]) for w in warehouse}
    months: list[dict[str, Any]] = []
    for m in reconciled:
        silver = by_month[m]["silver"]
        months.append(
            {
                "month": m,
                "games": int(by_month[m]["source"]["actual"]),
                "silver": int(silver["actual"]),
                "quarantined": int(by_month[m]["bronze"]["quarantined"])
                + int(silver["quarantined"]),
                "clickhouse": in_warehouse.get(m),
                "clickhouse_reconciled": ok(m, "clickhouse"),
            }
        )

    # Throughput per job and month over successful runs (slices of a month are summed).
    totals: dict[tuple[str, str], list[float]] = {}
    for r in runs:
        if (
            r["job"] in SUMMARY_JOBS
            and r["status"] == "success"
            and r["rows_out"] not in ("", "\\N")
        ):
            t = totals.setdefault((r["job"], r["month"]), [0.0, 0.0])
            t[0] += float(r["rows_in"]) if r["rows_in"] not in ("", "\\N") else 0.0
            t[1] += float(r["duration_s"])
    throughput = [
        {"job": j, "month": m, "rows": int(n), "seconds": round(s, 1),
         "rows_per_s": round(n / s) if s else None}
        for (j, m), (n, s) in sorted(totals.items())
    ]  # fmt: skip
    return {
        "months_reconciled": len(months),
        "games_reconciled": sum(x["games"] for x in months),
        "games_in_warehouse": sum(in_warehouse.values()),
        "largest_month": max(months, key=lambda x: int(x["games"]))["month"] if months else None,
        "months": months,
        "throughput": throughput,
    }


def export(query: Query, out: Path, logs: Path, force: bool = False) -> dict[str, str]:
    out.mkdir(parents=True, exist_ok=True)
    report = {}
    for name, sql in EXPORTS.items():
        report[name] = write_if_not_smaller(out / name, query(sql + " FORMAT CSVWithNames"), force)
    measure_dir = out / "measure"
    for f in sorted(logs.glob("measure-*.json")):
        measure_dir.mkdir(exist_ok=True)
        (measure_dir / f.name.removeprefix("measure-")).write_text(f.read_text().rstrip() + "\n")
        report[f"measure/{f.name.removeprefix('measure-')}"] = "copied"
    summary = summarize(
        read_csv(out / "reconciliation.csv"),
        read_csv(out / "pipeline_runs.csv"),
        read_csv(out / "warehouse_months.csv"),
    )
    (out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    report["summary.json"] = (
        f"{summary['months_reconciled']} months, {summary['games_reconciled']:,} games"
    )
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--force", action="store_true", help="write even if a table shrinks")
    args = parser.parse_args()
    from warehouse.load import admin

    ch = admin()
    try:
        ch.query("SELECT 1")
    except OSError as err:
        sys.exit(f"EXPORT failed: ClickHouse not reachable ({err}); run make up PROFILES=olap")
    logs = Path(os.environ.get("DATA_DIR", "data")) / "logs"
    for name, what in export(ch.query, OUT, logs, args.force).items():
        print(f"EXPORT {OUT / name}: {what}")


if __name__ == "__main__":
    main()
