"""Sliced-month tests (Phase 5): slice job, crash/resume, finalize. Run: `make test-spark`.

Local[2] Spark, local files, real Delta: a three-slice month with a bronze reject, a silver
reject, a game duplicated across slices, games with clocks, a table written before the
`slice` column existed, whole-month rows left from an earlier unsliced run, and crashes
between the steps of a slice.
"""

import contextlib
import json
import shutil
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.jobs import bronze, finalize, silver
from spark.jobs import slice as slice_job

MONTH = "2026-10"


def game(gid: str, white_elo: str = "1500", extra: str = "", moves: str = "1. e4 e5 1-0") -> str:
    return (
        f'[Event "Rated Blitz game"]\n[Site "https://lichess.org/{gid}"]\n'
        f'[White "w{gid}"]\n[Black "b{gid}"]\n[Result "1-0"]\n'
        f'[UTCDate "2026.10.05"]\n[UTCTime "12:00:00"]\n'
        f'[WhiteElo "{white_elo}"]\n[BlackElo "1500"]\n[ECO "C20"]\n'
        f'[Opening "King\'s Pawn Game"]\n[TimeControl "180+0"]\n[Termination "Normal"]\n'
        f"{extra}\n{moves}\n\n"
    )


CLOCKS = "1. e4 { [%clk 0:03:00] } e5 { [%clk 0:02:59] } 2. Nf3 { [%clk 0:02:55] } 1-0"
SLICES = [
    # slice 0: 3 games, one bronze reject (duplicate header key)
    [game("s0game01"), game("s0game02", moves=CLOCKS), game("s0bad001", extra='[White "x"]\n')],
    # slice 1: 3 games, one silver reject (Elo out of range), one copy of a slice-0 game
    [game("s1game01"), game("s1bad001", white_elo="9999"), game("s0game01")],
    # slice 2 (last): 1 game with clocks
    [game("s2game01", moves=CLOCKS)],
]


def check(name: str, cond: bool) -> None:
    print(f"TEST {'PASS' if cond else 'FAIL'} {name}")
    if not cond:
        raise AssertionError(name)


class CrashError(Exception):
    pass


def crash_at(stage: str):  # type: ignore[no-untyped-def]
    def hook(s: str) -> None:
        if s == stage:
            raise CrashError(stage)

    return hook


def write_slices(tmp: Path) -> None:
    raw = tmp / "raw" / MONTH
    for k, games in enumerate(SLICES):
        d = raw / f"slice-{k:02d}"
        d.mkdir(parents=True)
        key = f"raw/{MONTH}/slice-{k:02d}/chunk-00000.pgn"
        (tmp / key).write_text("".join(games), encoding="utf-8")
        chunks = [{"key": key, "games": len(games)}]
        (d / "_manifest.json").write_text(
            json.dumps(
                {"slice": k, "games": len(games), "chunks": chunks, "last": k == len(SLICES) - 1}
            )
        )
    total = sum(len(g) for g in SLICES)
    (raw / "_manifest.json").write_text(
        json.dumps({"month": MONTH, "sliced": True, "slices": len(SLICES), "games_total": total})
    )


def main() -> None:
    # A silver reject in a 3-game slice is 33%: relax DQ-08 for this fixture only.
    silver.PARSE_SUCCESS_MIN = 0.5
    bronze.MAX_REJECT_SHARE = 0.5  # slice 0 quarantines 1 of its 3 games on purpose
    spark = SparkSession.builder.master("local[2]").appName("test-slice").getOrCreate()
    tmp = Path(tempfile.mkdtemp())
    root = f"file://{tmp}"
    try:
        # A month written before Phase 5: tables without the `slice` column.
        spark.createDataFrame(
            [("old00001", "2016-01", 0, {"Site": "x"}, "1-0")],
            "game_id string, month string, chunk_id int, headers map<string,string>, "
            "movetext string",
        ).withColumn("_ingested_at", F.current_timestamp()).write.format("delta").partitionBy(
            "month"
        ).save(f"{root}/bronze/games_raw")

        # The same month processed whole first (an earlier unsliced run): rows with slice NULL.
        raw = tmp / "raw" / MONTH
        raw.mkdir(parents=True)
        (raw / "chunk-00000.pgn").write_text(game("wholerun"), encoding="utf-8")
        (raw / "_manifest.json").write_text(
            json.dumps(
                {
                    "month": MONTH,
                    "games_total": 1,
                    "chunks": [{"key": f"raw/{MONTH}/chunk-00000.pgn", "games": 1}],
                }
            )
        )
        check("whole-month bronze", bronze.run(spark, MONTH, root)["dq03_reconciled"])
        check("whole-month silver", silver.run(spark, MONTH, root)["reconciled"])
        (raw / "chunk-00000.pgn").unlink()
        (raw / "_manifest.json").unlink()

        write_slices(tmp)
        try:
            bronze.run(spark, MONTH, root)
            check("whole-month bronze refuses a sliced month", False)
        except SystemExit:
            check("whole-month bronze refuses a sliced month", True)

        # Slice 0, clean run.
        r0 = slice_job.process(spark, MONTH, 0, root)
        print("RESULT", json.dumps(r0))
        check("slice 0 bronze", (r0["bronze_rows"], r0["bronze_quarantine_rows"]) == (2, 1))
        check("slice 0 silver", r0["silver_rows"] == 2)
        check("slice 0 time stats", r0["time_stats_rows"] == 1)
        check(
            "slice 0 chunks deleted", not (tmp / f"raw/{MONTH}/slice-00/chunk-00000.pgn").exists()
        )
        check("slice 0 manifest kept", (tmp / f"raw/{MONTH}/slice-00/_manifest.json").exists())
        check("slice 0 done marker", (tmp / f"raw/{MONTH}/slice-00/_done").exists())
        sv = spark.read.format("delta").load(f"{root}/silver/games").where(F.col("month") == MONTH)
        ids = sorted(r["game_id"] for r in sv.collect())
        check("whole-month rows replaced by slice 0", ids == ["s0game01", "s0game02"])
        b = spark.read.format("delta").load(f"{root}/bronze/games_raw")
        check("slice 0 bronze retired", b.where(F.col("month") == MONTH).count() == 0)
        check("pre-Phase-5 month untouched", b.where(F.col("month") == "2016-01").count() == 1)

        # Slice 1: crash after bronze + raw cleanup, then rerun without chunks.
        with contextlib.suppress(CrashError):
            slice_job.process(spark, MONTH, 1, root, after_stage=crash_at("raw_cleanup"))
        check("crash left no done marker", not (tmp / f"raw/{MONTH}/slice-01/_done").exists())
        check(
            "chunks gone before rerun", not (tmp / f"raw/{MONTH}/slice-01/chunk-00000.pgn").exists()
        )
        r1 = slice_job.process(spark, MONTH, 1, root)
        print("RESULT", json.dumps(r1))
        check("slice 1 resumed from bronze", (r1["bronze_rows"], r1["silver_rows"]) == (3, 2))
        check("slice 1 silver reject", r1["silver_quarantine_rows"] == 1)

        # Slice 2: crash after the done marker, before bronze is retired; rerun retires it.
        with contextlib.suppress(CrashError):
            slice_job.process(spark, MONTH, 2, root, after_stage=crash_at("done"))
        b = spark.read.format("delta").load(f"{root}/bronze/games_raw")
        check("crash kept slice 2 bronze", b.where("month = '2026-10' AND slice = 2").count() == 1)
        r2 = slice_job.process(spark, MONTH, 2, root)
        check("slice 2 rerun returns done result", r2["silver_rows"] == 1 and r2["last"])
        b = spark.read.format("delta").load(f"{root}/bronze/games_raw")
        check("all slice bronze retired", b.where(F.col("month") == MONTH).count() == 0)

        # A rerun of a finished slice changes nothing.
        before = sv.count()
        slice_job.process(spark, MONTH, 0, root)
        check("done slice rerun is a no-op", sv.count() == before)

        # Finalize: one cross-slice duplicate moves to quarantine; the month reconciles.
        f1 = finalize.finalize(spark, MONTH, root)
        print("RESULT", json.dumps(f1))
        check("duplicate moved", f1["cross_slice_duplicates_moved"] == 1)
        check("month source", f1["source_games"] == 7 and f1["slices_cover_source"])
        check("month dq03", f1["dq03_reconciled"] and f1["bronze_quarantine_rows"] == 1)
        check(
            "month silver",
            f1["silver_reconciled"] and (f1["silver_rows"], f1["silver_quarantine_rows"]) == (4, 2),
        )
        check("month unique ids", f1["dq04_unique_ids"])
        sv = spark.read.format("delta").load(f"{root}/silver/games").where(F.col("month") == MONTH)
        kept = sv.where(F.col("game_id") == "s0game01").collect()
        check("first slice's copy kept", len(kept) == 1 and kept[0]["slice"] == 0)
        q = spark.read.format("delta").load(f"{root}/quarantine/games")
        dq = q.where("rule_failed = 'duplicate_game_id' AND layer = 'silver'").collect()
        check("duplicate quarantined with its slice", len(dq) == 1 and dq[0]["slice"] == 1)

        f2 = finalize.finalize(spark, MONTH, root)
        check(
            "finalize rerun is idempotent",
            f2["cross_slice_duplicates_moved"] == 0
            and (f2["silver_rows"], f2["silver_quarantine_rows"]) == (4, 2),
        )

        # Finalize refuses a month with a slice not done.
        (tmp / f"raw/{MONTH}/slice-01/_done").unlink()
        try:
            finalize.finalize(spark, MONTH, root)
            check("finalize refuses an unfinished month", False)
        except SystemExit:
            check("finalize refuses an unfinished month", True)
        print("TEST ALL PASSED")
    finally:
        spark.stop()
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
