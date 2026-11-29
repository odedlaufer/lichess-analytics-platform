"""Delete a month's raw chunks once its bronze has reconciled (PRD: raw/ is "deleted after
bronze succeeds"). The manifest is kept: it is the month's source-of-truth game count.

Refuses to delete unless the latest `ops.reconciliation` row for (month, bronze) says
reconciled. Re-running bronze for the month afterwards needs `make chunk` again.

    make raw-cleanup M=2016-01
"""

import argparse
import os
import sys

from mypy_boto3_s3 import S3Client

from ingest.download import validate_month
from ingest.s3 import make_s3_client
from ops.clickhouse import ClickHouseHTTP
from ops.runs import RunRecorder, default_sink


def chunk_objects(objects: list[tuple[str, int]], month: str) -> list[tuple[str, int]]:
    """Only the month's chunk files; never the manifest or anything else."""
    prefix = f"raw/{month}/chunk-"
    return [(k, s) for k, s in objects if k.startswith(prefix) and k.endswith(".pgn.zst")]


def bronze_reconciled(ch: ClickHouseHTTP, month: str) -> bool:
    out = ch.query(
        "SELECT reconciled FROM ops.reconciliation FINAL "
        f"WHERE month = '{validate_month(month)}' AND stage = 'bronze' FORMAT TSV"
    ).strip()
    return out in ("1", "true")


def list_objects(s3: S3Client, bucket: str, month: str) -> list[tuple[str, int]]:
    out: list[tuple[str, int]] = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=f"raw/{month}/"):
        out.extend((o["Key"], o["Size"]) for o in page.get("Contents", []))
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--month", required=True)
    args = parser.parse_args()
    month = validate_month(args.month)

    ch = ClickHouseHTTP.from_env()
    if not bronze_reconciled(ch, month):
        print(f"RAW_CLEANUP refused: bronze for {month} has not reconciled")
        sys.exit(1)

    s3, bucket = make_s3_client(), os.environ["LAKE_BUCKET"]
    with RunRecorder("raw_cleanup", month, default_sink()) as rec:
        chunks = chunk_objects(list_objects(s3, bucket, month), month)
        for i in range(0, len(chunks), 1000):
            batch = [{"Key": k} for k, _ in chunks[i : i + 1000]]
            s3.delete_objects(Bucket=bucket, Delete={"Objects": batch})  # type: ignore[typeddict-item]
        freed = sum(s for _, s in chunks)
        rec.set(bytes_out=freed)
        rec.details.update(chunks_deleted=len(chunks))
    print(f"RAW_CLEANUP month={month} chunks_deleted={len(chunks)} freed_mib={freed / 2**20:.0f}")


if __name__ == "__main__":
    main()
