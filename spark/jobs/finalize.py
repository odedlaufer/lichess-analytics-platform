"""Close a sliced month: month-level accounting and duplicates across slices (Phase 5, ADR-017).

Each slice reconciled on its own (spark/jobs/slice.py). This job checks the month as a whole
and writes the month-level rows the rest of the platform reads (`bronze` and `silver` in
ops.reconciliation, as for an unsliced month), so ch-load, the backfill's "complete" check
and the reconciliation report work unchanged.

1. Every slice up to the last one has its _done marker; the month manifest exists.
2. DQ-04 across slices: a game_id in silver in more than one slice keeps its first slice's
   row; later copies move to quarantine (layer 'silver', rule 'duplicate_game_id') with their
   stats rows removed. Quarantine first (MERGE: insert if absent), then delete (MERGE), so a
   crash between the two is repaired by a rerun and never loses or double-counts a game.
3. DQ-03 for the month: sum of the slices' bronze rows + bronze quarantine = source games.
   Silver for the month: silver + silver quarantine = sum of the slices' bronze rows.
   DQ-08 on the month's totals.

    make slice-finalize M=2026-10
"""

import argparse
import json
import time
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ops.runs import RunRecorder, Sink, default_sink
from spark.jobs import silver as silver_job
from spark.jobs.guard import DEFAULT_TIMEOUT_MIN, JobGuard
from spark.jobs.lake import (
    DEFAULT_LAKE_ROOT,
    read_json,
    read_manifest,
    slice_prefix,
    stage_metrics,
    table_path,
)
from spark.jobs.slice import DONE_MARKER

STATS_TABLES = ("game_time_stats", "game_eval_stats")


def slice_results(spark: SparkSession, root: str, month: str) -> list[dict[str, Any]]:
    manifest = read_manifest(spark, root, month)
    if not manifest.get("sliced"):
        raise SystemExit(f"finalize {month}: not a sliced month")
    results = []
    for k in range(int(manifest["slices"])):
        done = read_json(spark, slice_prefix(root, month, k) + DONE_MARKER)
        if done is None:
            raise SystemExit(f"finalize {month}: slice {k} is not done")
        results.append(done)
    if not results or not results[-1]["last"]:
        raise SystemExit(f"finalize {month}: the last slice is missing")
    return [{**r, "_manifest_games": manifest["games_total"]} for r in results]


def cross_slice_duplicates(silver: DataFrame) -> DataFrame:
    """(game_id, slice) of silver rows whose game_id already appears in an earlier slice."""
    first = silver.groupBy("game_id").agg(
        F.min("slice").alias("first_slice"), F.count("*").alias("n")
    )
    return (
        silver.join(first.where("n > 1"), "game_id")
        .where(F.col("slice") > F.col("first_slice"))
        .drop("first_slice", "n")
    )


def quarantine_duplicates(spark: SparkSession, root: str, month: str) -> int:
    silver_path = table_path(root, "silver", "games")
    silver = spark.read.format("delta").load(silver_path).where(F.col("month") == month)
    rows = cross_slice_duplicates(silver).collect()  # expected 0; tiny if not
    if not rows:
        return 0
    dups = spark.createDataFrame(rows, silver.schema)
    raw_cols = [c for c in silver.columns if c not in ("month", "slice", "_ingested_at")]
    q = dups.select(
        "month",
        F.lit("silver").alias("layer"),
        F.lit("duplicate_game_id").alias("rule_failed"),
        "game_id",
        F.lit(None).cast("int").alias("chunk_id"),
        F.to_json(F.struct(*raw_cols)).alias("raw_text"),
        F.current_timestamp().alias("_ingested_at"),
        "slice",
    )
    q.createOrReplaceTempView("_finalize_dups_q")
    dups.select("month", "game_id", "slice").createOrReplaceTempView("_finalize_dups")
    quarantine_path = table_path(root, "quarantine", "games")
    spark.sql(
        f"MERGE INTO delta.`{quarantine_path}` t USING _finalize_dups_q s "
        "ON t.layer = s.layer AND t.month = s.month AND t.rule_failed = s.rule_failed "
        "AND t.game_id = s.game_id AND t.slice = s.slice WHEN NOT MATCHED THEN INSERT *"
    )
    for name in ("games", *STATS_TABLES):
        spark.sql(
            f"MERGE INTO delta.`{table_path(root, 'silver', name)}` t USING _finalize_dups s "
            "ON t.month = s.month AND t.game_id = s.game_id AND t.slice = s.slice "
            "WHEN MATCHED THEN DELETE"
        )
    return len(rows)


def run(spark: SparkSession, month: str, root: str = DEFAULT_LAKE_ROOT) -> dict[str, Any]:
    started = time.monotonic()
    slices = slice_results(spark, month=month, root=root)
    source = int(slices[0]["_manifest_games"])
    moved = quarantine_duplicates(spark, root, month)

    def count(layer: str, name: str, cond: Any = None) -> int:
        df = spark.read.format("delta").load(table_path(root, layer, name))
        df = df.where(F.col("month") == month)
        return df.where(cond).count() if cond is not None else df.count()

    bronze_rows = sum(int(r["bronze_rows"]) for r in slices)
    bronze_q = count("quarantine", "games", F.col("layer") == "bronze")
    silver_rows = count("silver", "games")
    silver_q = count("quarantine", "games", F.col("layer") == "silver")
    distinct_ids = (
        spark.read.format("delta")
        .load(table_path(root, "silver", "games"))
        .where(F.col("month") == month)
        .select("game_id")
        .distinct()
        .count()
    )
    success = silver_rows / bronze_rows if bronze_rows else 0.0
    return {
        "month": month,
        "slices": len(slices),
        "source_games": source,
        "slice_source_games": sum(int(r["source_games"]) for r in slices),
        "bronze_rows": bronze_rows,
        "bronze_quarantine_rows": bronze_q,
        "silver_rows": silver_rows,
        "silver_quarantine_rows": silver_q,
        "cross_slice_duplicates_moved": moved,
        "parse_success": round(success, 6),
        "slices_cover_source": sum(int(r["source_games"]) for r in slices) == source,
        "dq03_reconciled": bronze_rows + bronze_q == source,
        "silver_reconciled": silver_rows + silver_q == bronze_rows,
        "dq04_unique_ids": distinct_ids == silver_rows,
        "dq08_ok": success >= silver_job.PARSE_SUCCESS_MIN,
        "seconds": round(time.monotonic() - started, 1),
    }


def record(rec: RunRecorder, result: dict[str, Any]) -> None:
    print("FINALIZE " + json.dumps(result))
    rec.set(
        rows_in=result["source_games"],
        rows_out=result["silver_rows"],
        rows_quarantined=result["bronze_quarantine_rows"] + result["silver_quarantine_rows"],
    )
    rec.details.update(result)
    rec.reconcile(
        "bronze",
        expected=result["source_games"],
        actual=result["bronze_rows"],
        quarantined=result["bronze_quarantine_rows"],
    )
    rec.reconcile(
        "silver",
        expected=result["bronze_rows"],
        actual=result["silver_rows"],
        quarantined=result["silver_quarantine_rows"],
    )


def check(result: dict[str, Any]) -> None:
    failed = [
        k
        for k in (
            "slices_cover_source",
            "dq03_reconciled",
            "silver_reconciled",
            "dq04_unique_ids",
            "dq08_ok",
        )
        if not result[k]
    ]
    if failed:
        raise SystemExit(f"finalize {result['month']}: failed {failed}")


def finalize(
    spark: SparkSession, month: str, root: str = DEFAULT_LAKE_ROOT, sink: Sink | None = None
) -> dict[str, Any]:
    with RunRecorder("finalize", month, sink) as rec:
        result = run(spark, month, root)
        rec.set(**stage_metrics(spark))
        record(rec, result)
        check(result)
    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)
    parser.add_argument("--lake-root", default=DEFAULT_LAKE_ROOT)
    parser.add_argument("--timeout-min", type=float, default=DEFAULT_TIMEOUT_MIN)
    args = parser.parse_args()

    spark = SparkSession.builder.appName(f"finalize-{args.month}").getOrCreate()
    try:
        with JobGuard(spark, f"finalize-{args.month}", args.timeout_min):
            finalize(spark, args.month, args.lake_root, default_sink())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
