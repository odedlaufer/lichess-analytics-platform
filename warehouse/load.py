"""Load one month of silver into ClickHouse (FR-CH2, DQ-12, ADR-003).

Three tables, each read through deltaLake() (the current Delta snapshot; no export, no extra
copy) and reconciled on its own: rows in ClickHouse for the month (FINAL, so reloads collapse)
must equal silver's rows. Counts go to ops.reconciliation, one stage per table. A table whose
month already reconciled is skipped unless --force.

    make ch-load M=2016-01
"""

import argparse
import os
import time
from dataclasses import dataclass

from ops.clickhouse import ClickHouseHTTP
from ops.months import validate_month
from ops.runs import RunRecorder, default_sink

LAKE = "http://seaweedfs:8333/lake"


@dataclass(frozen=True)
class Table:
    key: str
    stage: str
    source: str  # silver table path under the lake
    target: str
    columns: str
    loaded_filter: str = ""

    @property
    def silver(self) -> str:
        return f"deltaLake(lake_s3, url = '{LAKE}/{self.source}/')"


GAMES = Table(
    key="games",
    stage="clickhouse",
    source="silver/games",
    target="core.fct_games",
    loaded_filter=" AND source = 'dump'",
    columns="""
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
""",
)

TIME_STATS = Table(
    key="time_stats",
    stage="clickhouse_time_stats",
    source="silver/game_time_stats",
    target="core.fct_game_time_stats",
    columns="""
    assumeNotNull(game_id) AS game_id,
    assumeNotNull(month) AS month,
    white_final_clock_s,
    black_final_clock_s,
    white_avg_move_time_s,
    black_avg_move_time_s,
    ifNull(white_time_added_s, 0) AS white_time_added_s,
    ifNull(black_time_added_s, 0) AS black_time_added_s,
    assumeNotNull(time_trouble_white) AS time_trouble_white,
    assumeNotNull(time_trouble_black) AS time_trouble_black,
    CAST(assumeNotNull(clock_count) AS UInt16) AS clock_count
""",
)

EVAL_STATS = Table(
    key="eval_stats",
    stage="clickhouse_eval_stats",
    source="silver/game_eval_stats",
    target="core.fct_game_eval_stats",
    columns="""
    assumeNotNull(game_id) AS game_id,
    assumeNotNull(month) AS month,
    CAST(assumeNotNull(blunders_white) AS UInt16) AS blunders_white,
    CAST(assumeNotNull(blunders_black) AS UInt16) AS blunders_black,
    assumeNotNull(max_eval_swing_pawns) AS max_eval_swing_pawns,
    CAST(assumeNotNull(eval_count) AS UInt16) AS eval_count
""",
)

TABLES = (GAMES, TIME_STATS, EVAL_STATS)


def target_columns(table: Table = GAMES) -> list[str]:
    """Names of the selected columns (alias, or the bare column), in order."""
    names = []
    for item in table.columns.strip().rstrip(",").split(",\n"):
        expr = item.strip()
        names.append(expr.rsplit(" AS ", 1)[1] if " AS " in expr else expr)
    return names


# Small blocks, one thread. Measured on 40M silver rows over S3 under the 3 GB ClickHouse
# limit: default settings peak at 1.25 GiB (2026-10 on the laptop failed at 2.31 GiB with
# 95M rows); these peak at 535 MiB and were also the fastest (110 s vs 146 s).
LOAD_SETTINGS = (
    "max_threads = 1, max_insert_threads = 1, min_insert_block_size_rows = 65536, "
    "min_insert_block_size_bytes = 16777216, max_block_size = 8192, "
    "input_format_parquet_max_block_size = 8192"
)


def insert_sql(month: str, table: Table = GAMES) -> str:
    """INSERT with an explicit column list: ClickHouse maps INSERT ... SELECT by position."""
    m = validate_month(month)
    cols = ", ".join(target_columns(table))
    return (
        f"INSERT INTO {table.target} ({cols}) SELECT {table.columns} "
        f"FROM {table.silver} WHERE month = '{m}' SETTINGS {LOAD_SETTINGS}"
    )


def silver_count_sql(month: str, table: Table = GAMES) -> str:
    return f"SELECT count() FROM {table.silver} WHERE month = '{validate_month(month)}'"


def loaded_count_sql(month: str, table: Table = GAMES) -> str:
    return (
        f"SELECT count() FROM {table.target} FINAL "
        f"WHERE month = '{validate_month(month)}'{table.loaded_filter}"
    )


def reconciled_expected_sql(month: str, table: Table) -> str:
    """Silver count of the month's last reconciled load (empty if none reconciled)."""
    return (
        "SELECT expected FROM ops.reconciliation FINAL "
        f"WHERE month = '{validate_month(month)}' AND stage = '{table.stage}' AND reconciled "
        "FORMAT TSV"
    )


def already_loaded(reconciled_expected: str, silver_now: int) -> bool:
    """Skip only if the last reconciled load had exactly today's silver row count.

    A load that reconciled 0 = 0 before silver was written, or an older count (the month was
    reprocessed since), must not block loading the month as it is now. A table that is empty
    in silver and reconciled at 0 (no clocks before 2017-04) stays skipped.
    """
    value = reconciled_expected.strip()
    return value.isdigit() and int(value) == silver_now


def admin() -> ClickHouseHTTP:
    return ClickHouseHTTP(
        os.environ["CLICKHOUSE_URL"],
        os.environ["CLICKHOUSE_USER"],
        os.environ["CLICKHOUSE_PASSWORD"],
        timeout_s=1800,
    )


def load_table(ch: ClickHouseHTTP, rec: RunRecorder, month: str, table: Table) -> bool:
    expected = int(ch.query(silver_count_sql(month, table)).strip())
    t = time.monotonic()
    ch.query(insert_sql(month, table))
    insert_s = round(time.monotonic() - t, 1)
    actual = int(ch.query(loaded_count_sql(month, table)).strip())
    ok = rec.reconcile(table.stage, expected=expected, actual=actual)
    rec.details[table.key] = {"silver": expected, "clickhouse": actual, "insert_s": insert_s}
    print(
        f"CH_LOAD month={month} table={table.key} silver={expected} clickhouse={actual} "
        f"reconciled={ok} insert_s={insert_s}"
    )
    return ok


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--month", required=True)
    parser.add_argument("--force", action="store_true", help="reload tables already reconciled")
    args = parser.parse_args()
    month = validate_month(args.month)
    ch = admin()

    with RunRecorder("ch_load", month, default_sink()) as rec:
        failed = []
        for table in TABLES:
            if not args.force:
                silver_now = int(ch.query(silver_count_sql(month, table)).strip())
                if already_loaded(ch.query(reconciled_expected_sql(month, table)), silver_now):
                    print(
                        f"CH_LOAD month={month} table={table.key} skipped: already loaded "
                        f"({silver_now} rows reconciled)"
                    )
                    continue
            if not load_table(ch, rec, month, table):
                failed.append(table.key)
        if failed:
            raise SystemExit(f"ch-load {month}: DQ-12 failed for {failed}")


if __name__ == "__main__":
    main()
