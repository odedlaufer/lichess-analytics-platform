"""Reconciliation per month: Lichess published -> source -> bronze -> silver -> ClickHouse.

Reads the latest `ops.reconciliation` row per (month, stage) and Lichess's published counts.
Prints a Markdown table; exits non-zero if any month in the range is missing a stage or does
not reconcile (the Phase 2 gate).

    make recon-report FROM=2013-01 TO=2016-12
"""

import argparse
import json
import sys
from typing import Any

from ops.clickhouse import ClickHouseHTTP
from ops.months import months_between
from tools.lichess_counts import fetch_counts

STAGES = ("source", "bronze", "silver")


def load(ch: ClickHouseHTTP, months: list[str]) -> dict[str, dict[str, dict[str, Any]]]:
    quoted = ", ".join(f"'{m}'" for m in months)
    sql = (
        "SELECT month, stage, expected, actual, quarantined, reconciled "
        f"FROM ops.reconciliation FINAL WHERE month IN ({quoted}) FORMAT JSONEachRow"
    )
    out: dict[str, dict[str, dict[str, Any]]] = {}
    for line in ch.query(sql).splitlines():
        if line:
            r = json.loads(line)
            out.setdefault(r["month"], {})[r["stage"]] = r
    return out


def month_row(
    month: str,
    stages: dict[str, dict[str, Any]],
    published: int | None,
    require_clickhouse: bool = False,
) -> dict[str, Any]:
    src = stages.get("source", {}).get("actual")
    required = (*STAGES, "clickhouse") if require_clickhouse else STAGES
    ok = all(s in stages and bool(stages[s]["reconciled"]) for s in required)
    lichess_ok = published is not None and src is not None and int(src) == published
    return {
        "month": month,
        "lichess": published,
        "source": src,
        "bronze": stages.get("bronze", {}).get("actual"),
        "bronze_q": stages.get("bronze", {}).get("quarantined"),
        "silver": stages.get("silver", {}).get("actual"),
        "silver_q": stages.get("silver", {}).get("quarantined"),
        "clickhouse": stages.get("clickhouse", {}).get("actual"),
        "reconciled": ok,
        "matches_lichess": lichess_ok,
    }


def fmt(v: Any) -> str:
    if v is None:
        return "-"
    if isinstance(v, bool):
        return "✅" if v else "❌"
    return f"{int(v):,}"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--from", dest="start", required=True)
    parser.add_argument("--to", dest="end", required=True)
    parser.add_argument("--require-clickhouse", action="store_true", help="DQ-12 must pass")
    args = parser.parse_args()

    months = months_between(args.start, args.end)
    data = load(ClickHouseHTTP.from_env(), months)
    published = fetch_counts()
    rows = [
        month_row(m, data.get(m, {}), published.get(m), args.require_clickhouse) for m in months
    ]

    cols = (
        "month",
        "lichess",
        "source",
        "bronze",
        "bronze_q",
        "silver",
        "silver_q",
        "clickhouse",
        "reconciled",
        "matches_lichess",
    )
    print("| " + " | ".join(cols) + " |")
    print("|" + "---|" * len(cols))
    for r in rows:
        print("| " + " | ".join(r["month"] if c == "month" else fmt(r[c]) for c in cols) + " |")
    bad = [r["month"] for r in rows if not (r["reconciled"] and r["matches_lichess"])]
    total = sum(int(r["silver"] or 0) for r in rows)
    print(
        f"\nRECON months={len(rows)} ok={len(rows) - len(bad)} silver_games={total:,} failing={bad}"
    )
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
