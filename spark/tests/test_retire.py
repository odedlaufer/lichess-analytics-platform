"""bronze-retire on local Delta: retires only months whose downstream is done, and VACUUM with
0-hour retention removes their files from disk. Run in the Spark image."""

import shutil
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession

from spark.jobs import retire


class FakeOps:
    """ops tables: 2016-01 done, 2016-02 annotations failed."""

    def query(self, sql: str) -> str:
        done = "'2016-01'" in sql
        if "pipeline_runs" in sql:
            return "silver\tsuccess\nannotations\t" + ("success" if done else "failed") + "\n"
        return "1\n"


def check(name: str, cond: bool) -> None:
    print(f"TEST {'PASS' if cond else 'FAIL'} {name}")
    if not cond:
        raise AssertionError(name)


def parquet_files(root: Path, month: str) -> int:
    return len(list((root / "bronze" / "games_raw" / f"month={month}").glob("*.parquet")))


def main() -> None:
    spark = SparkSession.builder.master("local[2]").appName("test-retire").getOrCreate()
    tmp = Path(tempfile.mkdtemp())
    root = f"file://{tmp}"
    try:
        rows = [(f"g{i:07d}", "2016-01" if i % 2 else "2016-02", "1. e4 1-0") for i in range(200)]
        spark.createDataFrame(rows, "game_id string, month string, movetext string").repartition(
            4
        ).write.format("delta").partitionBy("month").save(f"{root}/bronze/games_raw")
        check(
            "files before", parquet_files(tmp, "2016-01") > 0 and parquet_files(tmp, "2016-02") > 0
        )

        result = retire.run(spark, ["2016-01", "2016-02"], FakeOps(), root)  # type: ignore[arg-type]
        print("RESULT", result)
        check("done month retired", list(result["retired"]) == ["2016-01"])
        check("incomplete month kept", result["skipped"] == {"2016-02": "downstream not complete"})
        check("rows left are the kept month", result["bronze_rows_remaining"] == 100)
        check("retired files removed from disk", parquet_files(tmp, "2016-01") == 0)
        check("kept month files untouched", parquet_files(tmp, "2016-02") > 0)

        again = retire.run(spark, ["2016-01"], FakeOps(), root)  # type: ignore[arg-type]
        check("rerun is a no-op", again["skipped"] == {"2016-01": "already retired"})
        print("TEST ALL PASSED")
    finally:
        spark.stop()
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
