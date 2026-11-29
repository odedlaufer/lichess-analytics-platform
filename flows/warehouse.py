"""Prefect flow: load months of silver into ClickHouse (core.fct_games).

Skips months whose latest `clickhouse` reconciliation passed (DQ-12); stops at the first
failure. New months are loaded by process-month's `ch-load` stage; this flow covers months
processed before that stage existed, or reloads with --force.

    make load-warehouse FROM=2013-01 TO=2016-12
"""

import argparse
from typing import Any

from prefect import flow, get_run_logger

from flows.pipeline import run_stage
from ops.clickhouse import ClickHouseHTTP
from ops.months import months_between, validate_month


def loaded(ch: ClickHouseHTTP, month: str) -> bool:
    out = ch.query(
        "SELECT countIf(reconciled) FROM ops.reconciliation FINAL "
        f"WHERE month = '{validate_month(month)}' AND stage = 'clickhouse' FORMAT TSV"
    ).strip()
    return out not in ("", "0")


@flow(name="load-warehouse")
def load_warehouse(start: str, end: str, force: bool = False) -> Any:
    logger = get_run_logger()
    ch = ClickHouseHTTP.from_env()
    results: dict[str, str] = {}
    for month in months_between(start, end):
        if not force and loaded(ch, month):
            results[month] = "skipped: loaded"
            continue
        try:
            run_stage.with_options(name="ch-load", task_run_name=f"ch-load-{month}")(
                "ch-load", month
            )
            results[month] = "done"
        except Exception as err:
            results[month] = f"failed: {str(err).splitlines()[0]}"
            logger.error(f"LOAD {month} failed: {str(err).splitlines()[0]}")
            break
    done = sum(v == "done" for v in results.values())
    skipped = sum(v.startswith("skipped") for v in results.values())
    failed = [m for m, v in results.items() if v.startswith("failed")]
    logger.info(f"LOAD summary: done={done} skipped={skipped} failed={failed}")
    if failed:
        raise RuntimeError(f"load-warehouse failed for {failed}")
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Load silver months into ClickHouse.")
    parser.add_argument("--from", dest="start", required=True)
    parser.add_argument("--to", dest="end", required=True)
    parser.add_argument("--force", action="store_true", help="reload loaded months")
    args = parser.parse_args()
    load_warehouse(args.start, args.end, force=args.force)


if __name__ == "__main__":
    main()
