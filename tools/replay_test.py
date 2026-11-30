"""Merge replay test (FR-CH4, ADR-004): a later monthly dump replaces live rows, zero duplicates.

On a scratch copy of core.fct_games (same engine, partitioning and sort key), never the real one:
1. insert N real games of month M as live rows (version 1, marked termination 'LIVE-REPLAY'),
   half of them from the month's first evening in UTC (Lichess cuts files at Paris midnight, so
   those games sit in the previous month's partition: live and dump rows must still merge);
2. load the whole month with the real loader's SQL (deltaLake -> version 2);
3. FINAL must show rows = silver's count, one row per game, no version 1 row and no marker left.

    make replay-test M=2016-01 N=1000
"""

import argparse
import json
import sys
from dataclasses import replace
from datetime import date
from typing import Any

from ops.clickhouse import ClickHouseHTTP
from ops.months import validate_month
from ops.runs import RunRecorder, default_sink
from warehouse.load import GAMES, admin, insert_sql, silver_count_sql, target_columns

SCRATCH = "core.fct_games_replay"
MARKER = "LIVE-REPLAY"


def month_start(month: str) -> str:
    y, m = map(int, validate_month(month).split("-"))
    return date(y, m, 1).isoformat()


def live_rows_sql(month: str, n: int) -> str:
    """N dump games of the month re-inserted as live rows; half from before the UTC month start."""
    m, start, half = validate_month(month), month_start(month), int(n) // 2
    cols = target_columns(GAMES)
    overrides = {
        "month": "'' AS month",
        "termination": f"'{MARKER}' AS termination",
        "source": "'live' AS source",
        "version": "toUInt8(1) AS version",
    }
    select = ", ".join(overrides.get(c, c) for c in cols)
    pick = (
        f"(SELECT game_id FROM core.fct_games FINAL WHERE month = '{m}' AND played_at < '{start}' "
        f"ORDER BY cityHash64(game_id) LIMIT {half}) UNION ALL "
        f"(SELECT game_id FROM core.fct_games FINAL WHERE month = '{m}' AND played_at >= '{start}' "
        f"ORDER BY cityHash64(game_id) LIMIT {int(n) - half})"
    )
    return (
        # Source columns are qualified: the SELECT's '' AS month would otherwise shadow the
        # month column in WHERE (ClickHouse resolves aliases there) and select nothing.
        f"INSERT INTO {SCRATCH} ({', '.join(cols)}) SELECT {select} FROM core.fct_games AS src "
        f"FINAL WHERE src.month = '{m}' AND src.game_id IN ({pick})"
    )


def summary_sql() -> str:
    return (
        "SELECT count() AS rows, uniqExact(game_id) AS games, countIf(version = 1) AS live_rows, "
        f"countIf(termination = '{MARKER}') AS markers FROM {SCRATCH} FINAL FORMAT JSONEachRow"
    )


def checks(
    before: dict[str, Any], after: dict[str, Any], n: int, silver: int, sampled_v2: int
) -> dict[str, bool]:
    return {
        "live rows in before the dump": before["rows"] == n and before["live_rows"] == n,
        "rows after = silver rows": after["rows"] == silver,
        "zero duplicates": after["games"] == after["rows"],
        "no live row left": after["live_rows"] == 0,
        "no marker left": after["markers"] == 0,
        "every sampled game replaced by the dump": sampled_v2 == n,
    }


def one(ch: ClickHouseHTTP, sql: str) -> dict[str, int]:
    """One JSON row of counts (ClickHouse quotes 64-bit integers in JSON, so convert)."""
    return {k: int(v) for k, v in json.loads(ch.query(sql).strip()).items()}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--month", default="2016-01")
    parser.add_argument("--n", type=int, default=1000)
    args = parser.parse_args()
    month, n = validate_month(args.month), args.n
    ch = admin()

    with RunRecorder("replay_test", month, default_sink()) as rec:
        for table in (SCRATCH, f"{SCRATCH}_ids"):  # leftovers of a failed earlier run
            ch.query(f"DROP TABLE IF EXISTS {table}")
        ch.query(f"CREATE TABLE {SCRATCH} AS core.fct_games")
        ch.query(live_rows_sql(month, n))
        sample = f"SELECT game_id FROM {SCRATCH} WHERE version = 1"
        ch.query(f"CREATE TABLE {SCRATCH}_ids ENGINE = Memory AS {sample}")
        before = one(ch, summary_sql())
        early = int(
            ch.query(f"SELECT countIf(played_at < '{month_start(month)}') FROM {SCRATCH}").strip()
        )

        silver = int(ch.query(silver_count_sql(month)).strip())
        ch.query(insert_sql(month, replace(GAMES, target=SCRATCH)))
        after = one(ch, summary_sql())
        sampled_v2 = int(
            ch.query(
                f"SELECT count() FROM {SCRATCH} FINAL WHERE version = 2 AND source = 'dump' "
                f"AND game_id IN (SELECT game_id FROM {SCRATCH}_ids)"
            ).strip()
        )

        result = checks(before, after, n, silver, sampled_v2)
        ok = all(result.values())
        rec.reconcile("replay", expected=n, actual=sampled_v2)
        rec.details.update(before=before, after=after, early_games=early, checks=result)
        print(
            f"REPLAY month={month} sample={n} (first-evening games: {early}) silver={silver} "
            f"before={before['rows']}xv1 after rows={after['rows']} games={after['games']} "
            f"v1_left={after['live_rows']} markers_left={after['markers']} "
            f"replaced={sampled_v2}/{n} match_rate={sampled_v2 / n:.1%}"
        )
        for name, passed in result.items():
            print(f"  {'PASS' if passed else 'FAIL'} {name}")
        ch.query(f"DROP TABLE IF EXISTS {SCRATCH}_ids")
        if ok:
            ch.query(f"DROP TABLE IF EXISTS {SCRATCH}")
        else:
            print(f"  scratch table {SCRATCH} kept for inspection")
            sys.exit(1)


if __name__ == "__main__":
    main()
