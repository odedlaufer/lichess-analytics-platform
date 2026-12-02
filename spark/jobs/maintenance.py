"""Delta maintenance for one month (FR-SP6), measured before and after.

- silver.games: OPTIMIZE ... ZORDER BY (played_at, eco), enabling data skipping on the columns
  analytics filter by. Z-ORDER rewrites every file, so it is skipped when the month's last
  change in the table history already was that Z-ORDER (idempotent reruns).
- Other month-partitioned tables: OPTIMIZE (bin-packing) only if the month has more than one
  file and they average under SMALL_FILE_MIB; rewriting healthy files gains nothing.
  bronze is never compacted: it is read once by silver and once by annotations, and a
  rewrite keeps a full duplicate for the 7-day retention (ADR-013).
- VACUUM with 7-day retention (168 h, Delta's default safety minimum), except quarantine:
  its old versions only hold rejects already replaced (one failed 2026-10 run left 6.4 GB),
  so it is vacuumed with 0-hour retention like bronze (ADR-018).

Per table and month: files and bytes before/after; plus a selective silver query (one day,
one ECO code) timed before and after (median of 3).
"""

import argparse
import json
import re
import statistics
import time
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ops.runs import RunRecorder, default_sink
from spark.jobs.guard import DEFAULT_TIMEOUT_MIN, JobGuard
from spark.jobs.lake import DEFAULT_LAKE_ROOT, stage_metrics, table_path, vacuum_now

SMALL_FILE_MIB = 128
NEVER_COMPACT = {("bronze", "games_raw")}
RETAIN_HOURS = 168
VACUUM_NOW = {("quarantine", "games")}
ZORDER = {("silver", "games"): ("played_at", "eco")}
TABLES = [
    ("bronze", "games_raw"),
    ("silver", "games"),
    ("silver", "game_time_stats"),
    ("silver", "game_eval_stats"),
    ("quarantine", "games"),
]


def month_files(spark: SparkSession, path: str, month: str) -> dict[str, float]:
    files = (
        spark.read.format("delta")
        .load(path)
        .where(F.col("month") == month)
        .select("_metadata.file_path", "_metadata.file_size")
        .distinct()
    )
    row = files.agg(F.count("*").alias("n"), F.sum("file_size").alias("b")).first()
    n = int(row["n"]) if row else 0
    b = int(row["b"] or 0) if row else 0
    return {
        "files": n,
        "mib": round(b / 2**20, 1),
        "avg_mib": round(b / 2**20 / n, 1) if n else 0.0,
    }


def probe_query_s(spark: SparkSession, root: str, month: str) -> float:
    """Median of 3 runs of a selective query: one day and one ECO code."""
    y, m = month.split("-")
    day, nxt = f"{y}-{m}-15", f"{y}-{m}-16"
    df = (
        spark.read.format("delta")
        .load(table_path(root, "silver", "games"))
        .where(
            (F.col("month") == month)
            & (F.col("played_at") >= F.lit(day).cast("timestamp"))
            & (F.col("played_at") < F.lit(nxt).cast("timestamp"))
            & (F.col("eco") == "B90")
        )
    )
    times = []
    for _ in range(3):
        t = time.monotonic()
        df.count()
        times.append(time.monotonic() - t)
    return round(statistics.median(times), 2)


def zorder_is_current(history: list[tuple[str, dict[str, str]]], month: str) -> bool:
    """True if nothing changed the month's data since its last Z-ORDER.

    `history` = (operation, operationParameters), newest first. An OPTIMIZE on this month
    decides (Z-ORDER or not); a data change scoped to another month (replaceWhere predicate)
    is ignored; any other data change (this month, or unscoped like an append) means the
    month needs Z-ORDER again.
    """
    # Writes keep the replaceWhere text (month = '2016-01'); OPTIMIZE stores the resolved
    # expression, possibly unquoted. Match the month either way, not inside a longer date.
    month_re = re.compile(rf"(?<![\d-]){re.escape(month)}(?![\d-])")
    for op, params in history:
        this_month = bool(month_re.search(json.dumps(params)))
        if op == "OPTIMIZE":
            if this_month:
                return params.get("zOrderBy", "[]") not in ("", "[]")
            continue
        if op.startswith("VACUUM"):
            continue
        if "predicate" in params and not this_month:
            continue  # data change scoped to another month
        return False
    return False


def already_zordered(spark: SparkSession, path: str, month: str) -> bool:
    rows = spark.sql(f"DESCRIBE HISTORY delta.`{path}`").orderBy(F.desc("version")).collect()
    return zorder_is_current(
        [(r["operation"], dict(r["operationParameters"] or {})) for r in rows], month
    )


def table_exists(spark: SparkSession, path: str) -> bool:
    try:
        spark.sql(f"DESCRIBE DETAIL delta.`{path}`").collect()
        return True
    except Exception:
        return False


def run(spark: SparkSession, month: str, root: str = DEFAULT_LAKE_ROOT) -> dict[str, Any]:
    started = time.monotonic()
    query_before = probe_query_s(spark, root, month)
    tables: dict[str, Any] = {}
    for layer, name in TABLES:
        path = table_path(root, layer, name)
        key = f"{layer}.{name}"
        if not table_exists(spark, path):
            tables[key] = {"skipped": "no table"}
            continue
        before = month_files(spark, path, month)
        zorder = ZORDER.get((layer, name))
        action = "none"
        metrics: dict[str, Any] = {}
        if zorder and before["files"] and already_zordered(spark, path, month):
            action = "skip: already z-ordered"
        elif before["files"] and (
            zorder
            or (
                (layer, name) not in NEVER_COMPACT
                and before["files"] > 1
                and before["avg_mib"] < SMALL_FILE_MIB
            )
        ):
            sql = f"OPTIMIZE delta.`{path}` WHERE month = '{month}'"
            if zorder:
                sql += f" ZORDER BY ({', '.join(zorder)})"
                action = "zorder"
            else:
                action = "compact"
            m = spark.sql(sql).first()
            if m is not None:
                met = m["metrics"].asDict()
                metrics = {k: met.get(k) for k in ("numFilesAdded", "numFilesRemoved")}
        after = month_files(spark, path, month)
        t = time.monotonic()
        if (layer, name) in VACUUM_NOW:
            vacuum_now(spark, path)
        else:
            spark.sql(f"VACUUM delta.`{path}` RETAIN {RETAIN_HOURS} HOURS")
        tables[key] = {
            "action": action,
            "before": before,
            "after": after,
            **metrics,
            "vacuum_s": round(time.monotonic() - t, 1),
        }
    query_after = probe_query_s(spark, root, month)
    return {
        "month": month,
        "tables": tables,
        "probe_query_s": {"before": query_before, "after": query_after},
        "seconds": round(time.monotonic() - started, 1),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)
    parser.add_argument("--lake-root", default=DEFAULT_LAKE_ROOT)
    parser.add_argument("--timeout-min", type=float, default=DEFAULT_TIMEOUT_MIN)
    args = parser.parse_args()

    spark = SparkSession.builder.appName(f"maintenance-{args.month}").getOrCreate()
    with RunRecorder("maintenance", args.month, default_sink()) as rec:
        try:
            with JobGuard(spark, f"maintenance-{args.month}", args.timeout_min):
                result = run(spark, args.month, args.lake_root)
            print("MAINTENANCE " + json.dumps(result))
            rec.set(**stage_metrics(spark))
            rec.details.update(result)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
