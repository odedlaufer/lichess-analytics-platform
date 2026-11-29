"""Measure Parquet codecs on one month of a lake table, on the cluster.

Writes the month's live rows once per codec as a Delta table in a temporary path (the same
write path as the pipeline: files written once, no copy-based commit), reports the size,
deletes the copy. Evidence for the storage decision (ADR-013).

    make codec-probe M=2016-01 TABLE=bronze/games_raw
"""

import argparse
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.jobs.guard import JobGuard
from spark.jobs.lake import DEFAULT_LAKE_ROOT

CODECS = ("snappy", "zstd")


def size_mib(spark: SparkSession, path: str) -> float:
    jvm = spark._jvm
    assert jvm is not None
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return round(float(fs.getContentSummary(p).getLength()) / 2**20, 1)


def delete(spark: SparkSession, path: str) -> None:
    jvm = spark._jvm
    assert jvm is not None
    p = jvm.org.apache.hadoop.fs.Path(path)
    p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).delete(p, True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)
    parser.add_argument("--table", default="bronze/games_raw")
    parser.add_argument("--lake-root", default=DEFAULT_LAKE_ROOT)
    args = parser.parse_args()

    spark = SparkSession.builder.appName(f"codec-probe-{args.month}").getOrCreate()
    src = (
        spark.read.format("delta")
        .load(f"{args.lake_root}/{args.table}")
        .where(F.col("month") == args.month)
    )
    sizes: dict[str, float] = {}
    with JobGuard(spark, f"codec-probe-{args.month}", timeout_min=20):
        for codec in CODECS:
            tmp = f"{args.lake_root}/_probe/{codec}"
            spark.conf.set("spark.sql.parquet.compression.codec", codec)
            src.write.format("delta").mode("overwrite").save(tmp)
            sizes[codec] = size_mib(spark, tmp)
            delete(spark, tmp)
    result = {
        "month": args.month,
        "table": args.table,
        **{f"{c}_mib": v for c, v in sizes.items()},
        "zstd_vs_snappy": round(sizes["zstd"] / sizes["snappy"], 3) if sizes["snappy"] else None,
    }
    print("CODEC " + json.dumps(result))
    spark.stop()


if __name__ == "__main__":
    main()
