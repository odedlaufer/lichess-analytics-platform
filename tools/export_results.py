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

Merges with the committed files, so a rebuilt stack (the demo, a benchmark) never erases
history. Logs (runs, benchmarks, DQ) are the union of both. Per-month tables (reconciliation,
warehouse) take a month from the stack only when the stack ran it completely (source, bronze
and silver reconciled) and not as a sample (`make month-sliced MAX_SLICES=`); otherwise the
committed rows of that month stay. --force writes the stack's tables as they are.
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
# Sort order of each table, the same as its export query.
ORDER = {
    "reconciliation.csv": ("month", "stage"),
    "pipeline_runs.csv": ("started_at", "job", "run_id"),
    "benchmark_results.csv": ("measured_at", "experiment", "variant", "stage"),
    "dq_results.csv": ("checked_at", "check_id", "month"),
    "warehouse_months.csv": ("month",),
}
PER_MONTH = ("reconciliation.csv", "warehouse_months.csv")
COMPLETE = ("source", "bronze", "silver")
# Months whose latest sliced run is a sample: their counts are not the month's results.
SAMPLES_SQL = (
    "SELECT month FROM ops.pipeline_runs WHERE job = 'slice' AND status = 'success' "
    "GROUP BY month HAVING argMax(JSONExtractBool(details, 'sample'), started_at) "
    "ORDER BY month FORMAT CSVWithNames"
)

Query = Callable[[str], str]


def records(text: str) -> list[str]:
    """Raw CSV records, exactly as written (a quoted field may hold newlines)."""
    out: list[str] = []
    start, quoted = 0, False
    for i, ch in enumerate(text):
        if ch == '"':
            quoted = not quoted
        elif ch == "\n" and not quoted:
            out.append(text[start:i])
            start = i + 1
    if text[start:].strip():
        out.append(text[start:])
    return [r for r in out if r.strip()]


def parse(record: str) -> list[str]:
    return next(csv.reader(io.StringIO(record)))


class Table:
    def __init__(self, text: str) -> None:
        recs = records(text)
        self.header = recs[0] if recs else ""
        self.cols = parse(self.header) if recs else []
        self.rows = [(r, dict(zip(self.cols, parse(r), strict=True))) for r in recs[1:]]

    def text(self, rows: list[tuple[str, dict[str, str]]]) -> str:
        return "".join(r + "\n" for r in [self.header, *(raw for raw, _ in rows)])


def complete_months(recon: Table) -> set[str]:
    done: dict[str, set[str]] = {}
    for _, r in recon.rows:
        if r["reconciled"] in ("true", "1"):
            done.setdefault(r["month"], set()).add(r["stage"])
    return {m for m, stages in done.items() if set(COMPLETE) <= stages}


def merge(name: str, committed: Table, stack: Table, replace: set[str]) -> tuple[str, int, int]:
    """Merged text of one table, its row count and how many rows came from the stack."""
    if committed.cols and stack.cols and committed.cols != stack.cols:
        raise SystemExit(f"EXPORT {name}: columns changed ({committed.cols} -> {stack.cols}); "
                         "rerun with FORCE=1 to rewrite it from the stack")  # fmt: skip
    base = stack if stack.cols else committed
    if not base.cols:
        return "", 0, 0
    if name in PER_MONTH:
        new = [r for r in stack.rows if r[1]["month"] in replace]
        rows = [r for r in committed.rows if r[1]["month"] not in replace] + new
    else:
        seen = {raw for raw, _ in committed.rows}
        new = [r for r in stack.rows if r[0] not in seen]
        rows = committed.rows + new
    rows.sort(key=lambda r: tuple(r[1].get(c, "") for c in ORDER[name]))
    return base.text(rows), len(rows), len(new)


def rows_in(text: str) -> int:
    """Data rows in a CSVWithNames text (header excluded)."""
    return max(0, len(records(text)) - 1)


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
    stack = {name: query(sql + " FORMAT CSVWithNames") for name, sql in EXPORTS.items()}
    samples = {r["month"] for _, r in Table(query(SAMPLES_SQL)).rows}
    committed = {
        name: Table((out / name).read_text() if (out / name).exists() else "") for name in EXPORTS
    }
    old_months = {r["month"] for t in PER_MONTH for _, r in committed[t].rows}
    new_recon = Table(stack["reconciliation.csv"])
    stack_months = {r["month"] for _, r in new_recon.rows}
    stack_months |= {r["month"] for _, r in Table(stack["warehouse_months.csv"]).rows}
    # A month comes from the stack if the stack ran it completely, or it is new (not a sample).
    replace = (complete_months(new_recon) | (stack_months - old_months)) - samples
    for name, text in stack.items():
        if force:
            (out / name).write_text(text)
            report[name] = f"{rows_in(text)} rows (forced from the stack)"
            continue
        merged, n, added = merge(name, committed[name], Table(text), replace)
        (out / name).write_text(merged)
        report[name] = f"{n} rows ({added} from the stack)"
    if samples and not force:
        report["samples"] = f"not taken as results: {sorted(samples)}"
    if not force:
        report["months"] = f"taken from the stack: {sorted(replace & stack_months)}"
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
    parser.add_argument("--force", action="store_true", help="write the stack as it is")
    args = parser.parse_args()
    from warehouse.load import admin

    ch = admin()
    try:
        ch.query("SELECT 1")
    except OSError as err:
        sys.exit(f"EXPORT failed: ClickHouse not reachable ({err}); run make up PROFILES=olap")
    logs = Path(os.environ.get("DATA_DIR", "data")) / "logs"
    for name, what in export(ch.query, OUT, logs, args.force).items():
        print(f"EXPORT {name}: {what}")


if __name__ == "__main__":
    main()
