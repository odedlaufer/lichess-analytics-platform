"""Prefect flow: load months of silver into ClickHouse (games, clock and eval stats).

Skips months whose warehouse tables all reconciled (DQ-12); stops at the first failure.
New months are loaded by process-month's `ch-load` stage; this flow covers months processed
before that stage existed. The loader itself skips tables already reconciled; to reload a
month on purpose, run `make ch-load M=... FORCE=1`.

    make load-warehouse FROM=2013-01 TO=2016-12
"""

import argparse
from typing import Any

from prefect import flow, get_run_logger

from flows.pipeline import ALERTS, run_stage
from ops.clickhouse import ClickHouseHTTP
from ops.months import months_between
from warehouse.load import TABLES, already_loaded, reconciled_expected_sql, silver_count_sql


def loaded(ch: ClickHouseHTTP, month: str) -> bool:
    """Every warehouse table of the month loaded with today's silver count (DQ-12)."""
    return all(
        already_loaded(
            ch.query(reconciled_expected_sql(month, table)),
            int(ch.query(silver_count_sql(month, table)).strip()),
        )
        for table in TABLES
    )


@flow(name="load-warehouse", **ALERTS)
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
    parser.add_argument(
        "--force", action="store_true", help="run ch-load even for months already loaded"
    )
    args = parser.parse_args()
    load_warehouse(args.start, args.end, force=args.force)


if __name__ == "__main__":
    main()
