"""A slice run on a lake written before Phase 5 (every table without `slice`), as on the laptop.

Regression: the first 2017-01 slice failed at bronze with UNRESOLVED_COLUMN `slice`: a slice
write's replaceWhere names the column before mergeSchema could add it. Run: `make test-spark`.
"""

import json
import shutil
import tempfile
from pathlib import Path

import zstandard
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.jobs import annotations, bronze, finalize, silver
from spark.jobs import slice as slice_job
from spark.tests.test_slice import CLOCKS, game

OLD, NEW = "2016-01", "2017-01"
TABLES = {
    "bronze/games_raw": ["month"],
    "silver/games": ["month"],
    "silver/game_time_stats": ["month"],
    "silver/game_eval_stats": ["month"],
    "quarantine/games": ["layer", "month"],
}


def check(name: str, cond: bool) -> None:
    print(f"TEST {'PASS' if cond else 'FAIL'} {name}")
    if not cond:
        raise AssertionError(name)


def on(day: str, text: str) -> str:
    return text.replace("2026.10.05", day)


def main() -> None:
    spark = SparkSession.builder.master("local[2]").appName("test-slice-old-schema").getOrCreate()
    tmp = Path(tempfile.mkdtemp())
    root = f"file://{tmp}"
    try:
        # 1. An old month processed whole, then every table rewritten in the pre-Phase-5 schema.
        raw = tmp / "raw" / OLD
        raw.mkdir(parents=True)
        old_games = on("2016.01.05", game("old00001") + game("old00002", moves=CLOCKS))
        (raw / "chunk-00000.pgn").write_text(old_games)
        (raw / "_manifest.json").write_text(
            json.dumps(
                {
                    "month": OLD,
                    "games_total": 2,
                    "chunks": [{"key": f"raw/{OLD}/chunk-00000.pgn", "games": 2}],
                }
            )
        )
        bronze.run(spark, OLD, root)
        silver.run(spark, OLD, root)
        annotations.run(spark, OLD, root)
        # A quarantine row so the quarantine table exists, as it does on a real lake.
        spark.createDataFrame(
            [(OLD, "bronze", "missing_game_id", None, 0, "x")],
            "month string, layer string, rule_failed string, game_id string, chunk_id int, "
            "raw_text string",
        ).withColumn("_ingested_at", F.current_timestamp()).write.format("delta").mode(
            "append"
        ).option("mergeSchema", "true").partitionBy("layer", "month").save(
            f"{root}/quarantine/games"
        )
        for table, parts in TABLES.items():
            path = f"{root}/{table}"
            df = spark.read.format("delta").load(path).drop("slice").localCheckpoint()
            df.write.format("delta").mode("overwrite").option(
                "overwriteSchema", "true"
            ).partitionBy(*parts).save(path)
            cols = spark.read.format("delta").load(path).columns
            check(f"{table} starts without slice", "slice" not in cols)

        # 2. A real slicer-style slice: zstd chunk and the slicer's manifest fields.
        new = "".join(on("2017.01.05", game(f"new{i:05d}")) for i in range(5))
        new += on("2017.01.05", game("newclk01", moves=CLOCKS))
        d = tmp / "raw" / NEW / "slice-00"
        d.mkdir(parents=True)
        key = f"raw/{NEW}/slice-00/chunk-00000.pgn.zst"
        (tmp / key).write_bytes(zstandard.ZstdCompressor(level=3).compress(new.encode()))
        chunk = {"key": key, "games": 6, "uncompressed_bytes": len(new), "compressed_bytes": 1}
        slice_manifest = {
            "slice": 0,
            "start_frame_offset": 0,
            "start_skip_bytes": 0,
            "next_frame_offset": 0,
            "next_skip_bytes": 0,
            "games": 6,
            "raw_bytes": len(new),
            "chunks": [chunk],
            "frames": 1,
            "frames_with_checksum": 1,
            "last": True,
        }
        (d / "_manifest.json").write_text(json.dumps(slice_manifest))
        (tmp / "raw" / NEW / "_manifest.json").write_text(
            json.dumps({"month": NEW, "sliced": True, "slices": 1, "games_total": 6})
        )

        # 3. The slice and the month on that lake.
        r = slice_job.process(spark, NEW, 0, root)
        print("RESULT", json.dumps(r))
        check("slice bronze", (r["bronze_rows"], r["bronze_quarantine_rows"]) == (6, 0))
        check("slice silver", (r["silver_rows"], r["silver_quarantine_rows"]) == (6, 0))
        check("slice time stats", r["time_stats_rows"] == 1)
        f = finalize.finalize(spark, NEW, root)
        check("month reconciles", f["dq03_reconciled"] and f["silver_reconciled"])
        for table in TABLES:
            df = spark.read.format("delta").load(f"{root}/{table}")
            check(f"{table} has slice now", "slice" in df.columns)
            old_rows = df.where(F.col("month") == OLD)
            check(
                f"{table}: old rows kept, slice NULL",
                old_rows.where("slice IS NOT NULL").count() == 0,
            )
        s = spark.read.format("delta").load(f"{root}/silver/games")
        check("old silver month untouched", s.where(F.col("month") == OLD).count() == 2)
        check("new silver month in slice 0", s.where(f"month = '{NEW}' AND slice = 0").count() == 6)
        b = spark.read.format("delta").load(f"{root}/bronze/games_raw")
        check("new bronze retired, old kept", b.where(F.col("month") == NEW).count() == 0)
        check("old bronze kept", b.where(F.col("month") == OLD).count() == 2)
        print("TEST ALL PASSED")
    finally:
        spark.stop()
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
