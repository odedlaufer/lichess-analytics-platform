"""Retire bronze for months whose downstream layers are done (ADR-014).

Bronze is a rebuildable cache: Lichess's dumps are the source of truth. A month's bronze is
deleted only if `ops` shows its silver reconciled and its latest silver and annotations runs
succeeded. One Spark app for a whole range; then VACUUM with 0-hour retention on bronze only,
so the space is released now (bronze has one writer, no concurrent readers and no need for
time travel). Silver keeps its normal 7-day retention.

    make bronze-retire FROM=2013-01 TO=2016-12
"""

import argparse
import json
import time
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ops.clickhouse import ClickHouseHTTP
from ops.months import months_between, validate_month
from ops.runs import RunRecorder, default_sink
from spark.jobs.guard import DEFAULT_TIMEOUT_MIN, JobGuard
from spark.jobs.lake import DEFAULT_LAKE_ROOT, table_path
from spark.jobs.maintenance import month_files

REQUIRED_JOBS = ("silver", "annotations")


def can_retire(latest_status: dict[str, str], silver_reconciled: bool) -> bool:
    return silver_reconciled and all(latest_status.get(j) == "success" for j in REQUIRED_JOBS)


def month_state(ch: ClickHouseHTTP, month: str) -> tuple[dict[str, str], bool]:
    m = validate_month(month)
    rows = ch.query(
        "SELECT job, argMax(status, started_at) FROM ops.pipeline_runs "
        f"WHERE month = '{m}' GROUP BY job FORMAT TSV"
    )
    latest = dict(line.split("\t", 1) for line in rows.splitlines() if line)
    rec = ch.query(
        "SELECT countIf(reconciled) FROM ops.reconciliation FINAL "
        f"WHERE month = '{m}' AND stage = 'silver' FORMAT TSV"
    ).strip()
    return latest, rec not in ("", "0")


def vacuum_now(spark: SparkSession, path: str) -> None:
    """VACUUM with 0-hour retention: bronze only (one writer, no readers, no time travel)."""
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    try:
        spark.sql(f"VACUUM delta.`{path}` RETAIN 0 HOURS")
    finally:
        spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "true")


def run(spark: SparkSession, months: list[str], ch: ClickHouseHTTP, root: str) -> dict[str, Any]:
    started = time.monotonic()
    path = table_path(root, "bronze", "games_raw")
    retired: dict[str, float] = {}
    skipped: dict[str, str] = {}
    for month in months:
        if not can_retire(*month_state(ch, month)):
            skipped[month] = "downstream not complete"
            continue
        files = month_files(spark, path, month)
        if not files["files"]:
            skipped[month] = "already retired"
            continue
        spark.sql(f"DELETE FROM delta.`{path}` WHERE month = '{month}'")
        retired[month] = files["mib"]
    vacuum_now(spark, path)
    remaining = spark.read.format("delta").load(path).agg(F.count("*")).first()
    return {
        "retired": retired,
        "retired_mib": round(sum(retired.values()), 1),
        "skipped": skipped,
        "bronze_rows_remaining": int(remaining[0]) if remaining else 0,
        "seconds": round(time.monotonic() - started, 1),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--from", dest="start", required=True)
    parser.add_argument("--to", dest="end", required=True)
    parser.add_argument("--lake-root", default=DEFAULT_LAKE_ROOT)
    parser.add_argument("--timeout-min", type=float, default=DEFAULT_TIMEOUT_MIN)
    args = parser.parse_args()

    months = months_between(args.start, args.end)
    label = args.start if args.start == args.end else f"{args.start}..{args.end}"
    spark = SparkSession.builder.appName(f"bronze-retire-{label}").getOrCreate()
    with RunRecorder(
        "bronze_retire", args.start if args.start == args.end else "", default_sink()
    ) as rec:
        try:
            with JobGuard(spark, f"bronze-retire-{label}", args.timeout_min):
                result = run(spark, months, ClickHouseHTTP.from_env(), args.lake_root)
            print("RETIRE " + json.dumps(result))
            rec.details.update(result)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
