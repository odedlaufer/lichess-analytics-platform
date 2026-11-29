"""Annotation stats tests (clocks, evals, DQ-09). Run inside the Spark image: `make test-spark`.

Expected values are worked out by hand in the comments.
"""

import shutil
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession

from spark.jobs import annotations

CLOCK_GAMES = [
    # 180+2. White clocks 180, 170, 150 -> final 150, used 180 + 3*2 - 150 = 36 -> 12.0 s/move.
    # Black 180, 160, 10 -> final 10, used 176 -> 58.67 s/move; 10 < max(18, 5) -> trouble.
    (
        "clk00001",
        "1. e4 { [%clk 0:03:00] } 1... e5 { [%clk 0:03:00] } 2. Nf3 { [%clk 0:02:50] } "
        "2... Nc6 { [%clk 0:02:40] } 3. Bb5 { [%clk 0:02:30] } 3... a6 { [%clk 0:00:10] } 1-0",
        180,
        2,
    ),
    # 60+0, White's clock rises 60 -> 80: the opponent gave time (Lichess "+15 s" button,
    # lag compensation). Kept: white_time_added_s = 20, avg = (60 + 0 + 20 - 80) / 2 = 0.
    (
        "clkbad01",
        "1. e4 { [%clk 0:01:00] } 1... e5 { [%clk 0:01:00] } 2. Nf3 { [%clk 0:01:20] } 1-0",
        60,
        0,
    ),
    # Fractional seconds are parsed.
    ("clkfrac1", "1. e4 { [%clk 0:00:14.5] } 1... e5 { [%clk 0:00:14.25] } 1-0", 15, 0),
]

EVAL_GAMES = [
    # cp 20, 30, -500, -510, +1000 (#3), -1000 (#-2). wc(30) = 0.055, wc(-500) = -0.725:
    # White's 2nd move drops White's wc by 0.78 >= 0.3 -> 1 white blunder. Black's moves
    # never lower Black's chances by 0.3. Max swing |1000 - (-1000)| = 2000 cp = 20 pawns.
    (
        "ev000001",
        "1. e4 { [%eval 0.2] } 1... e5 { [%eval 0.3] } 2. Qh5 { [%eval -5.0] } "
        "2... Nc6 { [%eval -5.1] } 3. Qxf7+ { [%eval #3] } 3... Kxf7 { [%eval #-2] } 0-1",
    ),
    # Black blunder: 0.0 -> 0.1 -> +4.0 after Black's move (Black's wc drops by ~0.62).
    (
        "ev000002",
        "1. d4 { [%eval 0.0] } 1... f6 { [%eval 0.1] } 2. e4 { [%eval 0.2] } "
        "2... g5 { [%eval 4.0] } 1-0",
    ),
    # A single eval: nothing to judge.
    ("ev000003", "1. d4 { [%eval 0.1] } 1-0"),
]


def check(name: str, cond: bool) -> None:
    print(f"TEST {'PASS' if cond else 'FAIL'} {name}")
    if not cond:
        raise AssertionError(name)


def main() -> None:
    spark = SparkSession.builder.master("local[2]").appName("test-annotations").getOrCreate()
    tmp = Path(tempfile.mkdtemp())
    root = f"file://{tmp}"
    month = "2017-04"
    try:
        bronze = [(g, month, {"TimeControl": f"{b}+{i}"}, m) for g, m, b, i in CLOCK_GAMES] + [
            (g, month, {"TimeControl": "300+0"}, m) for g, m in EVAL_GAMES
        ]
        # A game silver quarantined: present in bronze, must get no stats.
        bronze.append(("quaran01", month, {"TimeControl": "60+0"}, CLOCK_GAMES[0][1]))
        spark.createDataFrame(
            bronze, "game_id string, month string, headers map<string,string>, movetext string"
        ).write.format("delta").partitionBy("month").save(f"{root}/bronze/games_raw")
        spark.createDataFrame(
            [(month, "silver", "invalid_result", "quaran01")],
            "month string, layer string, rule_failed string, game_id string",
        ).write.format("delta").partitionBy("layer", "month").save(f"{root}/quarantine/games")
        silver = [(g, month, b, i, True, False) for g, _, b, i in CLOCK_GAMES] + [
            (g, month, 300, 0, False, True) for g, _ in EVAL_GAMES
        ]
        spark.createDataFrame(
            silver,
            "game_id string, month string, base_s int, increment_s int, "
            "has_clock boolean, has_eval boolean",
        ).write.format("delta").partitionBy("month").save(f"{root}/silver/games")

        result = annotations.run(spark, month, root)
        print("RESULT", result)
        check("time stats reconcile", result["time_reconciled"])
        check("rising clock is kept, not dropped", result["dq09_dropped"] == 0)
        check("time added counted", result["games_with_time_added"] == 1)
        check("eval rows", result["eval_stats_rows"] == 3)

        t = {
            r["game_id"]: r
            for r in spark.read.format("delta").load(f"{root}/silver/game_time_stats").collect()
        }
        g = t["clk00001"]
        check("final clocks", (g["white_final_clock_s"], g["black_final_clock_s"]) == (150.0, 10.0))
        check(
            "avg move time",
            (g["white_avg_move_time_s"], g["black_avg_move_time_s"]) == (12.0, 58.67),
        )
        check("time trouble", (g["time_trouble_white"], g["time_trouble_black"]) == (False, True))
        check("fractional seconds", t["clkfrac1"]["black_final_clock_s"] == 14.25)
        check(
            "time added measured",
            (t["clkbad01"]["white_time_added_s"], t["clkbad01"]["white_avg_move_time_s"])
            == (20.0, 0.0),
        )
        check("no time added in a normal game", t["clk00001"]["white_time_added_s"] == 0.0)
        check("silver-quarantined game excluded", "quaran01" not in t)

        e = {
            r["game_id"]: r
            for r in spark.read.format("delta").load(f"{root}/silver/game_eval_stats").collect()
        }
        check(
            "white blunder + mates",
            (e["ev000001"]["blunders_white"], e["ev000001"]["blunders_black"]) == (1, 0),
        )
        check("max swing capped at mate", e["ev000001"]["max_eval_swing_pawns"] == 20.0)
        check(
            "black blunder",
            (e["ev000002"]["blunders_white"], e["ev000002"]["blunders_black"]) == (0, 1),
        )
        check(
            "single eval",
            (e["ev000003"]["blunders_white"], e["ev000003"]["max_eval_swing_pawns"]) == (0, 0.0),
        )

        again = annotations.run(spark, month, root)
        check("rerun idempotent", (again["time_stats_rows"], again["eval_stats_rows"]) == (3, 3))
        print("TEST ALL PASSED")
    finally:
        spark.stop()
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
