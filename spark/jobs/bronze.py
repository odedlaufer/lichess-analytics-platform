"""Bronze: raw chunks -> bronze.games_raw (Delta), one row per game. FR-SP2, DQ-03, DQ-04.

Reads exactly the chunks listed in ``raw/{month}/_manifest.json`` (or, with ``--slice k``, in
``raw/{month}/slice-{k}/_manifest.json``: one slice of a large month, Phase 5). Records are split on
``\\n[Event `` (one record per game; Spark decompresses zstd natively). Nothing is
interpreted beyond structure: headers become a map, movetext stays a string.

Structural rejects go to quarantine.games (layer='bronze') with a rule name:
  no_headers, duplicate_header_keys, missing_game_id, duplicate_game_id (DQ-04: the first
  copy by chunk is kept, later copies are quarantined).

Reconciliation (DQ-03): bronze rows + bronze quarantine rows must equal the manifest's
games_total, read back from the written Delta tables; otherwise the job exits non-zero.
Reject share: more than MAX_REJECT_SHARE of the games quarantined also fails the job (every
2013-2016 month had 0); a format change upstream then stops the run at bronze, with the
rules and a sample, instead of passing an empty month on as "reconciled".
Writes replace only this month or slice (replaceWhere, see lake.Scope), so reruns never
duplicate (FR-DL5). Within a sliced month, duplicates across slices are found by finalize.
"""

import argparse
import json
import time
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from ops.runs import RunRecorder, default_sink
from spark.jobs.guard import DEFAULT_TIMEOUT_MIN, JobGuard
from spark.jobs.lake import (
    DEFAULT_LAKE_ROOT,
    Scope,
    ensure_slice_column,
    read_manifest,
    read_slice_manifest,
    stage_metrics,
    table_path,
)

RECORD_SEP = "\n[Event "
HEADER_RE = r'(?m)^\[([A-Za-z0-9_]+) "(.*)"\]$'
# Site is https://lichess.org/<id> in older dumps and https://lichess.org/game/<id> in recent
# ones (seen in 2026-10; 2017-01 still has the old form).
SITE_GAME_ID_RE = r'(?m)^\[Site "https?://lichess\.org/(?:game/)?([A-Za-z0-9]{8})"\]$'
MAX_REJECT_SHARE = 0.0001
MOVETEXT_RE = r"(?s)\n[ \t]*\n(.*?)\s*$"
CHUNK_ID_RE = r"chunk-(\d+)"


def read_raw(spark: SparkSession, paths: list[str]) -> DataFrame:
    return (
        spark.read.option("lineSep", RECORD_SEP)
        .text(paths)
        .select("value", F.col("_metadata.file_name").alias("file_name"))
    )


def parse_games(raw: DataFrame, month: str) -> DataFrame:
    """One row per record with structure extracted and a reject reason (null = valid)."""
    value = F.col("value")
    pgn = F.when(value.startswith("[Event "), value).otherwise(F.concat(F.lit("[Event "), value))
    # Headers end at the first blank line. The three header patterns scan only that block
    # (~25% of a recent record, whose movetext carries a clock on every move); only the
    # movetext pattern needs the whole record. Computed once in a first projection.
    head = F.substring_index("pgn", "\n\n", 1)
    df = raw.select(
        F.regexp_extract("file_name", CHUNK_ID_RE, 1).cast("int").alias("chunk_id"),
        pgn.alias("pgn"),
    ).select(
        "chunk_id",
        "pgn",
        F.regexp_extract_all(head, F.lit(HEADER_RE), F.lit(1)).alias("_keys"),
        F.regexp_extract_all(head, F.lit(HEADER_RE), F.lit(2)).alias("_vals"),
        F.regexp_extract(head, SITE_GAME_ID_RE, 1).alias("_game_id"),
    )
    keys, vals, game_id = F.col("_keys"), F.col("_vals"), F.col("_game_id")
    unique_keys: Column = F.size(F.array_distinct(keys)) == F.size(keys)

    return df.select(
        F.when(game_id != "", game_id).alias("game_id"),
        F.lit(month).alias("month"),
        "chunk_id",
        F.when(unique_keys, F.map_from_arrays(keys, vals)).alias("headers"),
        F.regexp_extract("pgn", MOVETEXT_RE, 1).alias("movetext"),
        "pgn",
        F.when(F.size(keys) == 0, "no_headers")
        .when(~unique_keys, "duplicate_header_keys")
        .when(game_id == "", "missing_game_id")
        .alias("reject_reason"),
    )


def split_bronze_quarantine(
    parsed: DataFrame, scope: Scope | None = None
) -> tuple[DataFrame, DataFrame]:
    slice_col = (scope or Scope("")).slice_col()
    valid = parsed.where(F.col("reject_reason").isNull())
    invalid = parsed.where(F.col("reject_reason").isNotNull())

    # Duplicates are rare: find their ids (small), then rank only those rows.
    dup_ids = (
        valid.groupBy("game_id")
        .count()
        .where("count > 1")
        .select("game_id", F.lit(True).alias("_dup"))
    )
    flagged = valid.join(F.broadcast(dup_ids), "game_id", "left")
    unique_rows = flagged.where(F.col("_dup").isNull()).drop("_dup")
    ranked = flagged.where(F.col("_dup")).withColumn(
        "_rn", F.row_number().over(Window.partitionBy("game_id").orderBy("chunk_id", "pgn"))
    )

    now = F.current_timestamp()
    bronze_cols = ["game_id", "month", "chunk_id", "headers", "movetext"]
    bronze = (
        unique_rows.select(*bronze_cols)
        .unionByName(ranked.where("_rn = 1").select(*bronze_cols))
        .withColumn("_ingested_at", now)
        .withColumn("slice", slice_col)
    )

    q_cols: list[Column | str] = [
        "month",
        F.lit("bronze").alias("layer"),
        F.col("reject_reason").alias("rule_failed"),
        "game_id",
        "chunk_id",
        F.col("pgn").alias("raw_text"),
    ]
    quarantine = (
        invalid.select(*q_cols)
        .unionByName(
            ranked.where("_rn > 1")
            .withColumn("reject_reason", F.lit("duplicate_game_id"))
            .select(*q_cols)
        )
        .withColumn("_ingested_at", now)
        .withColumn("slice", slice_col)
    )
    return bronze, quarantine


def load_manifest(spark: SparkSession, root: str, scope: Scope) -> dict[str, Any]:
    if scope.slice is not None:
        return read_slice_manifest(spark, root, scope.month, scope.slice)
    manifest = read_manifest(spark, root, scope.month)
    if manifest.get("sliced"):
        raise SystemExit(f"bronze {scope.month}: the month was sliced; run it per slice")
    return manifest


def run(
    spark: SparkSession, month: str, root: str = DEFAULT_LAKE_ROOT, slice: int | None = None
) -> dict[str, Any]:
    started = time.monotonic()
    scope = Scope(month, slice)
    manifest = load_manifest(spark, root, scope)
    paths = [f"{root}/{c['key']}" for c in manifest["chunks"]]
    bronze_path = table_path(root, "bronze", "games_raw")
    quarantine_path = table_path(root, "quarantine", "games")

    bronze, quarantine = split_bronze_quarantine(parse_games(read_raw(spark, paths), month), scope)
    ensure_slice_column(spark, bronze_path, scope)
    ensure_slice_column(spark, quarantine_path, scope)

    (
        bronze.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", scope.replace_where())
        .option("mergeSchema", "true")  # adds `slice` to tables written before Phase 5
        .partitionBy("month")
        .save(bronze_path)
    )
    (
        quarantine.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", scope.replace_where("layer = 'bronze' AND "))
        .option("mergeSchema", "true")
        .partitionBy("layer", "month")
        .save(quarantine_path)
    )

    # DQ-03 / DQ-04 on what was actually written.
    b = spark.read.format("delta").load(bronze_path).where(scope.rows())
    q = (
        spark.read.format("delta")
        .load(quarantine_path)
        .where((F.col("layer") == "bronze") & scope.rows())
    )
    bronze_rows = b.count()
    distinct_ids = b.select("game_id").distinct().count()
    rules = {r["rule_failed"]: r["count"] for r in q.groupBy("rule_failed").count().collect()}
    quarantine_rows = sum(rules.values())
    expected = int(manifest["games_total"])

    result: dict[str, Any] = {
        "month": month,
        "slice": slice,
        "manifest_games": expected,
        "bronze_rows": bronze_rows,
        "quarantine_rows": quarantine_rows,
        "quarantine_by_rule": rules,
        "chunks": len(paths),
        "dq03_reconciled": bronze_rows + quarantine_rows == expected,
        "reject_share": round(quarantine_rows / expected, 6) if expected else 0.0,
        "dq04_unique_ids": distinct_ids == bronze_rows,
        "seconds": round(time.monotonic() - started, 1),
    }
    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)
    parser.add_argument("--lake-root", default=DEFAULT_LAKE_ROOT)
    parser.add_argument("--timeout-min", type=float, default=DEFAULT_TIMEOUT_MIN)
    args = parser.parse_args()

    spark = SparkSession.builder.appName(f"bronze-{args.month}").getOrCreate()
    with RunRecorder("bronze", args.month, default_sink()) as rec:
        try:
            with JobGuard(spark, f"bronze-{args.month}", args.timeout_min):
                result = run(spark, args.month, args.lake_root)
            record(rec, spark, result)
        finally:
            spark.stop()
        check(result)


def record(rec: RunRecorder, spark: SparkSession, result: dict[str, Any]) -> None:
    """Print the result and write its metrics and reconciliation (FR-SP8, DQ-03)."""
    print("BRONZE " + json.dumps(result))
    rec.set(
        rows_in=result["manifest_games"],
        rows_out=result["bronze_rows"],
        rows_quarantined=result["quarantine_rows"],
        **stage_metrics(spark),
    )
    rec.details.update(
        slice=result["slice"],
        chunks=result["chunks"],
        quarantine_by_rule=result["quarantine_by_rule"],
        app_id=spark.sparkContext.applicationId,
    )
    rec.reconcile(
        Scope(result["month"], result["slice"]).stage("bronze"),
        expected=result["manifest_games"],
        actual=result["bronze_rows"],
        quarantined=result["quarantine_rows"],
    )


def check(result: dict[str, Any]) -> None:
    label = Scope(result["month"], result["slice"]).label
    if not (result["dq03_reconciled"] and result["dq04_unique_ids"]):
        raise SystemExit(f"bronze {label}: reconciliation failed")
    if result["reject_share"] > MAX_REJECT_SHARE:
        raise SystemExit(
            f"bronze {label}: {result['quarantine_rows']} of {result['manifest_games']} games "
            f"quarantined ({result['reject_share']:.2%} > {MAX_REJECT_SHARE:.2%}): "
            f"{result['quarantine_by_rule']}; sample: quarantine.games layer='bronze'"
        )


if __name__ == "__main__":
    main()
