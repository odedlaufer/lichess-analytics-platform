"""One slice of a sliced month, start to finish, in one Spark app (Phase 5, ADR-017).

The slicer (ingest/slicer.py) writes a large month into the lake slice by slice and waits for
each slice to be marked done before it writes far ahead. This job takes slice k through:

    bronze (DQ-03 on the slice)  -> _bronze marker -> delete the slice's raw chunks
    silver (DQ-05..08, contract) -> annotations (DQ-09) -> _done marker -> delete the
    slice's bronze rows (VACUUM 0 h, ADR-014)

so at most one slice of raw chunks and one slice of bronze sit on disk at a time. One app for
all stages saves the ~20 s fixed Spark cost per stage (BM-1).

Markers in raw/{month}/slice-{k}/ make reruns safe at any point:
  _bronze  bronze reconciled; holds its result. Chunks may be deleted after it, so a rerun
           skips bronze and reruns silver and annotations from the bronze rows.
  _done    silver and annotations succeeded; holds every stage's result (finalize sums the
           per-slice bronze counts from it). A rerun only repeats the idempotent bronze delete.

    make slice-process M=2026-10 K=3
"""

import argparse
import json
import time
from collections.abc import Callable
from typing import Any

from pyspark.sql import SparkSession

from ops.runs import RunRecorder, Sink, default_sink
from spark.jobs import annotations, bronze, silver
from spark.jobs.guard import DEFAULT_TIMEOUT_MIN, JobGuard
from spark.jobs.lake import (
    DEFAULT_LAKE_ROOT,
    Scope,
    delete_path,
    read_json,
    read_slice_manifest,
    slice_prefix,
    table_path,
    write_json,
)
from spark.jobs.retire import vacuum_now

BRONZE_MARKER, DONE_MARKER = "_bronze", "_done"


def delete_raw_chunks(spark: SparkSession, root: str, manifest: dict[str, Any]) -> int:
    """Delete the slice's chunk files; the slice manifest stays (lineage, resume)."""
    return sum(delete_path(spark, f"{root}/{c['key']}") for c in manifest["chunks"])


def retire_bronze(spark: SparkSession, root: str, scope: Scope) -> None:
    path = table_path(root, "bronze", "games_raw")
    spark.sql(f"DELETE FROM delta.`{path}` WHERE month = '{scope.month}' AND slice = {scope.slice}")
    vacuum_now(spark, path)


def process(
    spark: SparkSession,
    month: str,
    k: int,
    root: str = DEFAULT_LAKE_ROOT,
    sink: Sink | None = None,
    after_stage: Callable[[str], None] = lambda stage: None,
) -> dict[str, Any]:
    """Run slice k to done; returns the _done marker's content.

    `after_stage` is called after each step (tests use it to simulate a crash there).
    """
    started = time.monotonic()
    scope = Scope(month, k)
    prefix = slice_prefix(root, month, k)
    done = read_json(spark, prefix + DONE_MARKER)
    if done is not None:
        print(f"SLICE {scope.label}: already done; making sure its bronze is retired")
        retire_bronze(spark, root, scope)
        return done

    manifest = read_slice_manifest(spark, root, month, k)
    b = read_json(spark, prefix + BRONZE_MARKER)
    if b is None:
        with RunRecorder("bronze", month, sink) as rec:
            b = bronze.run(spark, month, root, slice=k)
            bronze.record(rec, spark, b)
            bronze.check(b)
        write_json(spark, prefix + BRONZE_MARKER, b)
        after_stage("bronze")
    else:
        print(f"SLICE {scope.label}: bronze already reconciled; skipping it")
    deleted = delete_raw_chunks(spark, root, manifest)
    after_stage("raw_cleanup")

    with RunRecorder("silver", month, sink) as rec:
        s = silver.run(spark, month, root, slice=k)
        silver.record(rec, spark, s)
        silver.record_dq(rec, sink, month, s)
        silver.check(s)
    after_stage("silver")

    with RunRecorder("annotations", month, sink) as rec:
        a = annotations.run(spark, month, root, slice=k)
        annotations.record(rec, spark, a)
        annotations.record_dq(rec, a)
        annotations.check(a)
    after_stage("annotations")

    result = {
        "month": month,
        "slice": k,
        "last": bool(manifest.get("last")),
        "source_games": int(manifest["games_total"]),
        "bronze_rows": b["bronze_rows"],
        "bronze_quarantine_rows": b["quarantine_rows"],
        "silver_rows": s["silver_rows"],
        "silver_quarantine_rows": s["quarantine_rows"],
        "time_stats_rows": a["time_stats_rows"],
        "eval_stats_rows": a["eval_stats_rows"],
        "raw_chunks_deleted": deleted,
        "seconds": round(time.monotonic() - started, 1),
    }
    write_json(spark, prefix + DONE_MARKER, result)
    after_stage("done")
    retire_bronze(spark, root, scope)
    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)
    parser.add_argument("--slice", type=int, required=True)
    parser.add_argument("--lake-root", default=DEFAULT_LAKE_ROOT)
    parser.add_argument("--timeout-min", type=float, default=DEFAULT_TIMEOUT_MIN)
    args = parser.parse_args()

    label = Scope(args.month, args.slice).label
    spark = SparkSession.builder.appName(f"slice-{label}").getOrCreate()
    try:
        with JobGuard(spark, f"slice-{label}", args.timeout_min):
            result = process(spark, args.month, args.slice, args.lake_root, default_sink())
        print("SLICE " + json.dumps(result))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
