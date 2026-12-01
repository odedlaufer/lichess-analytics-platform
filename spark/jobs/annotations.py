"""Clock and eval stats from movetext annotations. FR-SP4, DQ-09. Spark SQL only (no UDFs).

Regexes go into SQL as raw literals (r'...'): normal SQL literals would eat the backslashes.

Formats (measured, PRD Q3): `[%clk H:MM:SS]` = clock remaining after the move, present from
2017-04; `[%eval 0.24]` / `[%eval #-3]` = engine eval after the move from White's view,
present on analysed games in every month.

silver.game_time_stats (games with clocks and a base time):
  white/black_final_clock_s, white/black_avg_move_time_s,
  time_trouble_white/black = the side's clock fell below max(10% of base, 5 s).
  white/black_time_added_s = sum of clock rises beyond the increment (> 1 s): Lichess's
  "give more time" button (+15 s per click) and lag compensation. Average move time
  includes it: (base + n * increment + added - final) / n.
  DQ-09: every clock parses and is >= 0; a violating game gets no stats row (the game
  itself stays in silver). Rises are measured, not rejected (ADR-010 addendum).

silver.game_eval_stats (games with evals):
  blunders_white/black with Lichess's rule (lila Advice.scala): winning chances
  wc = 2 / (1 + exp(-0.00368208 * cp)) - 1, cp capped at +/-1000 (mate = +/-1000);
  a move that lowers the mover's wc by >= 0.3 is a blunder. The first ply has no
  "before" eval and is not judged. max_eval_swing_pawns = largest |cp change| / 100.
"""

import argparse
import json
import time
from typing import Any

from pyspark import StorageLevel
from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ops.dq import dq_row
from ops.runs import RunRecorder, default_sink
from spark.jobs.guard import DEFAULT_TIMEOUT_MIN, JobGuard
from spark.jobs.lake import (
    DEFAULT_LAKE_ROOT,
    Scope,
    ensure_slice_column,
    stage_metrics,
    table_path,
)
from spark.jobs.silver import TIME_CONTROL_RE

CLK_RE = r"\[%clk (\d+:\d{2}:\d{2}(?:\.\d+)?)\]"
EVAL_RE = r"\[%eval ([^\]]+)\]"
BLUNDER_DROP = 0.3
CP_CAP = 1000
TROUBLE_SHARE, TROUBLE_MIN_S = 0.1, 5.0
CLOCK_TOLERANCE_S = 1.0


def clock_stats(games: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(valid stats rows, games dropped by DQ-09). See clock_frame."""
    frame = clock_frame(games)
    return frame.where("dq09_ok").drop("dq09_ok"), frame.where("NOT dq09_ok").select(
        "game_id", "month"
    )


def clock_frame(games: DataFrame) -> DataFrame:
    """One row per game with clocks: stats columns plus `dq09_ok`.

    Input columns: game_id, month, movetext, base_s, increment_s.
    """
    secs = F.expr(
        f"transform(regexp_extract_all(movetext, r'{CLK_RE}', 1), t -> "
        "cast(split(t, ':')[0] as double) * 3600 + cast(split(t, ':')[1] as double) * 60 "
        "+ cast(split(t, ':')[2] as double))"
    )
    df = games.where(F.col("base_s").isNotNull()).withColumn("clk", secs).where(F.size("clk") > 0)
    df = df.withColumn("w", F.expr("filter(clk, (x, i) -> i % 2 = 0)")).withColumn(
        "b", F.expr("filter(clk, (x, i) -> i % 2 = 1)")
    )
    tol = CLOCK_TOLERANCE_S

    def added(col: str) -> Any:
        # Neighbours are paired with zip_with over two slices, so the array is referenced
        # outside the lambda only. Indexing it inside a lambda (col[i]) makes Spark re-run
        # the whole regex extraction per element: quadratic (ADR-010 addendum).
        rises = (
            f"zip_with(slice({col}, 2, size({col})), slice({col}, 1, size({col}) - 1), "
            "(cur, prev) -> cur - prev - increment_s)"
        )
        return F.expr(
            f"CASE WHEN size({col}) < 2 THEN 0.0 "
            f"ELSE aggregate({rises}, 0.0D, (acc, r) -> acc + IF(r > {tol}, r, 0.0D)) END"
        )

    df = (
        df.withColumn("dq09_ok", F.expr("forall(clk, x -> x IS NOT NULL AND x >= 0)"))
        .withColumn("w_added", added("w"))
        .withColumn("b_added", added("b"))
    )
    threshold = F.greatest(F.col("base_s") * TROUBLE_SHARE, F.lit(TROUBLE_MIN_S))

    def final(col: str) -> Any:
        return F.when(F.size(col) > 0, F.element_at(col, -1))

    def avg_move(col: str, added_col: str) -> Any:
        n = F.size(col)
        used = F.col("base_s") + n * F.col("increment_s") + F.col(added_col) - F.element_at(col, -1)
        return F.when(n > 0, F.greatest(F.round(used / n, 2), F.lit(0.0)))

    return df.select(
        "game_id",
        "month",
        final("w").alias("white_final_clock_s"),
        final("b").alias("black_final_clock_s"),
        avg_move("w", "w_added").alias("white_avg_move_time_s"),
        avg_move("b", "b_added").alias("black_avg_move_time_s"),
        F.col("w_added").alias("white_time_added_s"),
        F.col("b_added").alias("black_time_added_s"),
        F.coalesce(F.array_min("w") < threshold, F.lit(False)).alias("time_trouble_white"),
        F.coalesce(F.array_min("b") < threshold, F.lit(False)).alias("time_trouble_black"),
        F.size("clk").alias("clock_count"),
        F.current_timestamp().alias("_ingested_at"),
        "dq09_ok",
    )


def eval_stats(games: DataFrame) -> DataFrame:
    """Input: game_id, month, movetext. One row per game with at least one eval."""
    cp = F.expr(
        f"transform(regexp_extract_all(movetext, r'{EVAL_RE}', 1), e -> CASE "
        f"WHEN e LIKE '#-%' THEN -{CP_CAP} WHEN e LIKE '#%' THEN {CP_CAP} "
        f"ELSE least(greatest(try_cast(e AS double) * 100, -{CP_CAP}), {CP_CAP}) END)"
    )
    df = (
        games.withColumn("cp", cp)
        .where(F.size("cp") > 0)
        .where(F.expr("forall(cp, x -> x IS NOT NULL)"))
        .withColumn("wc", F.expr("transform(cp, c -> 2 / (1 + exp(-0.00368208 * c)) - 1)"))
    )
    # Per-ply changes via zip_with over neighbouring slices (linear; see clock_stats).
    # Element j of `dwc` is ply j + 1: White moved on even plies (odd j), Black on odd plies.
    dwc = "zip_with(slice(wc, 2, size(wc)), slice(wc, 1, size(wc) - 1), (cur, prev) -> cur - prev)"
    dcp = "zip_with(slice(cp, 2, size(cp)), slice(cp, 1, size(cp) - 1), (cur, prev) -> cur - prev)"
    drop = BLUNDER_DROP
    return df.select(
        "game_id",
        "month",
        F.expr(f"size(filter({dwc}, (d, j) -> j % 2 = 1 AND -d >= {drop}))").alias(
            "blunders_white"
        ),
        F.expr(f"size(filter({dwc}, (d, j) -> j % 2 = 0 AND d >= {drop}))").alias("blunders_black"),
        F.expr(
            f"CASE WHEN size(cp) < 2 THEN 0.0 "
            f"ELSE array_max(transform({dcp}, d -> abs(d))) / 100 END"
        ).alias("max_eval_swing_pawns"),
        F.size("cp").alias("eval_count"),
        F.current_timestamp().alias("_ingested_at"),
    )


def silver_quarantined_ids(spark: SparkSession, root: str, scope: Scope) -> DataFrame | None:
    try:
        q = spark.read.format("delta").load(table_path(root, "quarantine", "games"))
    except AnalysisException:  # no quarantine table yet
        return None
    return q.where((F.col("layer") == "silver") & scope.rows()).select("game_id")


def source(spark: SparkSession, root: str, scope: Scope) -> DataFrame:
    """Bronze games of the month that are in silver, without joining silver.

    Time control comes from bronze headers (same rule as silver); games silver quarantined
    are removed with a broadcast anti-join on the (tiny) quarantine ids. No shuffle.
    """
    tc = F.col("headers")["TimeControl"]
    bronze = (
        spark.read.format("delta")
        .load(table_path(root, "bronze", "games_raw"))
        .where(scope.rows())
        .select(
            "game_id",
            "month",
            "movetext",
            F.regexp_extract(tc, TIME_CONTROL_RE, 1).try_cast("int").alias("base_s"),
            F.regexp_extract(tc, TIME_CONTROL_RE, 2).try_cast("int").alias("increment_s"),
        )
    )
    quarantined = silver_quarantined_ids(spark, root, scope)
    if quarantined is None:
        return bronze
    return bronze.join(F.broadcast(quarantined), "game_id", "left_anti")


def write_month(df: DataFrame, root: str, name: str, scope: Scope) -> None:
    ensure_slice_column(df.sparkSession, table_path(root, "silver", name), scope)
    (
        df.withColumn("slice", scope.slice_col())
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", scope.replace_where())
        .option("mergeSchema", "true")  # additive columns only; removals still fail
        .partitionBy("month")
        .save(table_path(root, "silver", name))
    )


def run(
    spark: SparkSession, month: str, root: str = DEFAULT_LAKE_ROOT, slice: int | None = None
) -> dict[str, Any]:
    started = time.monotonic()
    scope = Scope(month, slice)
    games = source(spark, root, scope)

    # Clock stats are computed once and persisted: the write, the DQ-09 count and the
    # sample all reuse them instead of re-reading and re-parsing the month (ADR-010).
    frame = clock_frame(games.where(F.col("movetext").contains("[%clk"))).persist(
        StorageLevel.MEMORY_AND_DISK
    )
    try:
        write_month(frame.where("dq09_ok").drop("dq09_ok"), root, "game_time_stats", scope)
        dropped = frame.where("NOT dq09_ok")
        dropped_n = dropped.count()
        dropped_sample = [r["game_id"] for r in dropped.select("game_id").limit(5).collect()]
        time_added_games = frame.where(
            "dq09_ok AND (white_time_added_s > 0 OR black_time_added_s > 0)"
        ).count()
    finally:
        frame.unpersist()
    write_month(
        eval_stats(games.where(F.col("movetext").contains("[%eval"))),
        root,
        "game_eval_stats",
        scope,
    )

    def written(name: str) -> DataFrame:
        return spark.read.format("delta").load(table_path(root, "silver", name)).where(scope.rows())

    # Independent side of the reconciliation: silver's own flags.
    silver = (
        spark.read.format("delta").load(table_path(root, "silver", "games")).where(scope.rows())
    )
    with_clock = silver.where("has_clock AND base_s IS NOT NULL").count()
    with_eval = silver.where("has_eval").count()
    time_rows = written("game_time_stats").count()
    eval_rows = written("game_eval_stats").count()
    return {
        "month": month,
        "slice": slice,
        "games_with_clock": with_clock,
        "time_stats_rows": time_rows,
        "dq09_dropped": dropped_n,
        "dq09_dropped_sample": dropped_sample,
        "games_with_time_added": time_added_games,
        "games_with_eval": with_eval,
        "eval_stats_rows": eval_rows,
        "time_reconciled": time_rows + dropped_n == with_clock,
        "eval_reconciled": eval_rows <= with_eval,
        "seconds": round(time.monotonic() - started, 1),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)
    parser.add_argument("--lake-root", default=DEFAULT_LAKE_ROOT)
    parser.add_argument("--timeout-min", type=float, default=DEFAULT_TIMEOUT_MIN)
    args = parser.parse_args()

    spark = SparkSession.builder.appName(f"annotations-{args.month}").getOrCreate()
    with RunRecorder("annotations", args.month, default_sink()) as rec:
        try:
            with JobGuard(spark, f"annotations-{args.month}", args.timeout_min):
                result = run(spark, args.month, args.lake_root)
            record(rec, spark, result)
        finally:
            spark.stop()
        record_dq(rec, result)
        check(result)


def record(rec: RunRecorder, spark: SparkSession, result: dict[str, Any]) -> None:
    print("ANNOTATIONS " + json.dumps(result))
    rec.set(
        rows_in=result["games_with_clock"] + result["games_with_eval"],
        rows_out=result["time_stats_rows"] + result["eval_stats_rows"],
        rows_quarantined=result["dq09_dropped"],
        **stage_metrics(spark),
    )
    rec.details.update(result)


def record_dq(rec: RunRecorder, result: dict[str, Any]) -> None:
    rec.write(
        "ops.dq_results",
        dq_row(
            rec.run_id,
            result["month"],
            "silver",
            "DQ-09",
            "pass" if result["dq09_dropped"] == 0 else "warn",
            {
                k: result[k]
                for k in ("slice", "games_with_clock", "dq09_dropped", "dq09_dropped_sample")
            },
        ),
    )


def check(result: dict[str, Any]) -> None:
    if not result["time_reconciled"]:
        label = Scope(result["month"], result["slice"]).label
        raise SystemExit(f"annotations {label}: time stats do not reconcile")


if __name__ == "__main__":
    main()
