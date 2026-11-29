"""Maintenance tests: Z-ORDER compacts silver, small files elsewhere are compacted,
healthy months are left alone, missing tables are skipped. Run in the Spark image.
"""

import shutil
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.jobs import maintenance

MONTH = "2016-01"


def check(name: str, cond: bool) -> None:
    print(f"TEST {'PASS' if cond else 'FAIL'} {name}")
    if not cond:
        raise AssertionError(name)


def main() -> None:
    spark = SparkSession.builder.master("local[2]").appName("test-maintenance").getOrCreate()
    tmp = Path(tempfile.mkdtemp())
    root = f"file://{tmp}"
    try:
        base = datetime(2016, 1, 1)
        rows = [
            (f"g{i:07d}", MONTH, base + timedelta(minutes=7 * i), ["B90", "C20", "A10"][i % 3])
            for i in range(3000)
        ]
        games = spark.createDataFrame(
            rows, "game_id string, month string, played_at timestamp, eco string"
        )
        # silver: 12 small files -> Z-ORDER must rewrite them
        games.repartition(12).write.format("delta").partitionBy("month").save(
            f"{root}/silver/games"
        )
        # eval stats: 8 small files -> compacted (average far below the threshold)
        games.select("game_id", "month", F.lit(1).alias("blunders_white")).repartition(
            8
        ).write.format("delta").partitionBy("month").save(f"{root}/silver/game_eval_stats")

        # bronze: 6 small files -> never compacted (ADR-013)
        games.select("game_id", "month").repartition(6).write.format("delta").partitionBy(
            "month"
        ).save(f"{root}/bronze/games_raw")

        result = maintenance.run(spark, MONTH, root)
        print("RESULT", result)
        t = result["tables"]

        check("silver z-ordered", t["silver.games"]["action"] == "zorder")
        check(
            "silver files reduced",
            t["silver.games"]["after"]["files"] < t["silver.games"]["before"]["files"] == 12,
        )
        check("small files compacted", t["silver.game_eval_stats"]["action"] == "compact")
        check("eval files reduced", t["silver.game_eval_stats"]["after"]["files"] == 1)
        check(
            "bronze never compacted",
            t["bronze.games_raw"]["action"] == "none"
            and t["bronze.games_raw"]["after"]["files"] == 6,
        )
        check("missing tables skipped", t["silver.game_time_stats"] == {"skipped": "no table"})
        check(
            "data unchanged",
            spark.read.format("delta").load(f"{root}/silver/games").count() == 3000,
        )
        check("probe query timed", result["probe_query_s"]["after"] >= 0)

        for h in spark.sql(f"DESCRIBE HISTORY delta.`{root}/silver/games`").collect():
            print("HISTORY", h["version"], h["operation"], dict(h["operationParameters"] or {}))
        again = maintenance.run(spark, MONTH, root)
        check(
            "rerun skips the z-order",
            again["tables"]["silver.games"]["action"] == "skip: already z-ordered",
        )
        check(
            "rerun leaves the compact month alone",
            again["tables"]["silver.game_eval_stats"]["action"] == "none",
        )
        spark.createDataFrame([("gnew00001", MONTH, base, "B90")], games.schema).write.format(
            "delta"
        ).mode("append").save(f"{root}/silver/games")
        third = maintenance.run(spark, MONTH, root)
        check(
            "new write to the month -> z-order again",
            third["tables"]["silver.games"]["action"] == "zorder",
        )
        print("TEST ALL PASSED")
    finally:
        spark.stop()
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
