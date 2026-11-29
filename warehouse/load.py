"""Load one month of silver into core.fct_games (FR-CH2, DQ-12, ADR-003).

Reads silver through ClickHouse's deltaLake() (the current Delta snapshot; no export, no
extra copy), inserts with version 2 (monthly dump), then reconciles: rows in ClickHouse for
the month (FINAL, so reloads collapse) must equal silver's rows. The counts go to
ops.reconciliation as stage `clickhouse`; a mismatch fails the run.

    make ch-load M=2016-01
"""

import argparse
import os
import time

from ops.clickhouse import ClickHouseHTTP
from ops.months import validate_month
from ops.runs import RunRecorder, default_sink

SILVER = "deltaLake(lake_s3, url = 'http://seaweedfs:8333/lake/silver/games/')"

COLUMNS = """
    assumeNotNull(game_id) AS game_id,
    assumeNotNull(month) AS month,
    toDateTime64(assumeNotNull(played_at), 3, 'UTC') AS played_at,
    assumeNotNull(speed) AS speed,
    CAST(base_s AS Nullable(UInt32)) AS base_s,
    CAST(increment_s AS Nullable(UInt32)) AS increment_s,
    assumeNotNull(white) AS white,
    assumeNotNull(black) AS black,
    CAST(white_elo AS Nullable(UInt16)) AS white_elo,
    CAST(black_elo AS Nullable(UInt16)) AS black_elo,
    CAST(white_rating_diff AS Nullable(Int16)) AS white_rating_diff,
    CAST(black_rating_diff AS Nullable(Int16)) AS black_rating_diff,
    white_title,
    black_title,
    assumeNotNull(result) AS result,
    ifNull(termination, '') AS termination,
    tournament_id,
    assumeNotNull(eco) AS eco,
    ifNull(opening_family, '') AS opening_family,
    opening_variation,
    CAST(assumeNotNull(ply_count) AS UInt16) AS ply_count,
    assumeNotNull(has_clock) AS has_clock,
    assumeNotNull(has_eval) AS has_eval,
    'dump' AS source,
    toUInt8(2) AS version
"""


def target_columns() -> list[str]:
    """Names of the selected columns (alias, or the bare column), in order."""
    names = []
    for item in COLUMNS.strip().rstrip(",").split(",\n"):
        expr = item.strip()
        names.append(expr.rsplit(" AS ", 1)[1] if " AS " in expr else expr)
    return names


def insert_sql(month: str) -> str:
    """INSERT with an explicit column list: ClickHouse maps INSERT ... SELECT by position."""
    m = validate_month(month)
    cols = ", ".join(target_columns())
    return f"INSERT INTO core.fct_games ({cols}) SELECT {COLUMNS} FROM {SILVER} WHERE month = '{m}'"


def silver_count_sql(month: str) -> str:
    return f"SELECT count() FROM {SILVER} WHERE month = '{validate_month(month)}'"


def loaded_count_sql(month: str) -> str:
    return (
        "SELECT count() FROM core.fct_games FINAL "
        f"WHERE month = '{validate_month(month)}' AND source = 'dump'"
    )


def admin() -> ClickHouseHTTP:
    return ClickHouseHTTP(
        os.environ["CLICKHOUSE_URL"],
        os.environ["CLICKHOUSE_USER"],
        os.environ["CLICKHOUSE_PASSWORD"],
        timeout_s=1800,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--month", required=True)
    args = parser.parse_args()
    month = validate_month(args.month)
    ch = admin()

    with RunRecorder("ch_load", month, default_sink()) as rec:
        expected = int(ch.query(silver_count_sql(month)).strip())
        t = time.monotonic()
        ch.query(insert_sql(month))
        insert_s = round(time.monotonic() - t, 1)
        actual = int(ch.query(loaded_count_sql(month)).strip())
        rec.set(rows_in=expected, rows_out=actual)
        rec.details.update(insert_seconds=insert_s)
        ok = rec.reconcile("clickhouse", expected=expected, actual=actual)
        print(
            f"CH_LOAD month={month} silver={expected} clickhouse={actual} "
            f"reconciled={ok} insert_s={insert_s} rows_per_s={expected / max(insert_s, 0.1):,.0f}"
        )
        if not ok:
            raise SystemExit(f"ch-load {month}: DQ-12 failed ({actual} != {expected})")


if __name__ == "__main__":
    main()
