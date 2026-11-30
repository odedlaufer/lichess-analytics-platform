"""Phase 4 gate: live latency and uptime over a capture window, plus the replay test.

The session is the capture window found in the data: from the first to the last status poll in
the last N hours. Within it:
- end-to-end latency: Lichess's createdAt -> row in ClickHouse, for games-by-users starts, using
  each game's first observation and only games created after the session began (+30 s): games
  already running at connect arrive via withCurrentGames with their age, not a latency;
- pipeline latency: collector -> ClickHouse for the session's status rows;
- uptime: share of the session's minutes that have status polls (PRD: >= 99%);
- dead letters in the session; the latest replay test must have passed (FR-CH4).

    make live-gate HOURS=6
"""

import argparse
import json
import sys
from typing import Any

from warehouse.load import admin

E2E_P95_LIMIT_S = 5.0
PIPELINE_P95_LIMIT_S = 5.0
UPTIME_MIN = 0.99
MIN_SAMPLES = 20
CONNECT_GRACE_S = 30
STATS = "count() AS n, quantile(0.5)(d) AS p50_s, quantile(0.95)(d) AS p95_s, max(d) AS max_s"


def session_sql(hours: int) -> str:
    return (
        "SELECT min(polled_at) AS start, max(polled_at) AS end, "
        "dateDiff('minute', min(polled_at), max(polled_at)) + 1 AS minutes, "
        "uniqExact(toStartOfMinute(polled_at)) AS minutes_with_polls "
        f"FROM live.user_status WHERE polled_at > now() - INTERVAL {int(hours)} HOUR "
        "FORMAT JSONEachRow"
    )


def e2e_sql(start: str, end: str) -> str:
    return (
        f"SELECT {STATS} "
        "FROM (SELECT game_id, "
        "dateDiff('millisecond', any(event_time), min(ingested_at)) / 1000 AS d "
        "FROM live.game_events WHERE source = 'games_by_users' AND event = 'started' "
        f"AND event_time > parseDateTime64BestEffort('{start}', 3, 'UTC') "
        f"+ INTERVAL {CONNECT_GRACE_S} SECOND "
        f"AND event_time <= parseDateTime64BestEffort('{end}', 3, 'UTC') "
        "GROUP BY game_id) FORMAT JSONEachRow"
    )


def pipeline_sql(start: str, end: str) -> str:
    return (
        f"SELECT {STATS} "
        "FROM (SELECT dateDiff('millisecond', polled_at, ingested_at) / 1000 AS d "
        "FROM live.user_status "
        f"WHERE polled_at BETWEEN parseDateTime64BestEffort('{start}', 3, 'UTC') "
        f"AND parseDateTime64BestEffort('{end}', 3, 'UTC')) FORMAT JSONEachRow"
    )


def dlq_sql(start: str, end: str) -> str:
    return (
        "SELECT count() FROM live.dlq "
        f"WHERE at BETWEEN parseDateTime64BestEffort('{start}', 3, 'UTC') "
        f"AND parseDateTime64BestEffort('{end}', 3, 'UTC')"
    )


REPLAY_SQL = (
    "SELECT countIf(reconciled) FROM ops.reconciliation FINAL WHERE stage = 'replay' FORMAT TSV"
)


def verdict(
    session: dict[str, Any], e2e: dict[str, Any], pipeline: dict[str, Any], replay_ok: bool
) -> dict[str, bool]:
    uptime = int(session["minutes_with_polls"]) / max(int(session["minutes"]), 1)
    e2e_n = int(e2e["n"])
    return {
        f"end-to-end samples >= {MIN_SAMPLES}": e2e_n >= MIN_SAMPLES,
        f"end-to-end p95 < {E2E_P95_LIMIT_S:g} s": e2e_n > 0
        and float(e2e["p95_s"]) < E2E_P95_LIMIT_S,
        f"pipeline p95 < {PIPELINE_P95_LIMIT_S:g} s": int(pipeline["n"]) > 0
        and float(pipeline["p95_s"]) < PIPELINE_P95_LIMIT_S,
        f"uptime >= {UPTIME_MIN:.0%}": uptime >= UPTIME_MIN,
        "replay test passed": replay_ok,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--hours", type=int, default=6)
    args = parser.parse_args()
    ch = admin()
    ch.query("SYSTEM FLUSH LOGS")

    session = json.loads(ch.query(session_sql(args.hours)).strip())
    if int(session["minutes_with_polls"]) == 0:
        print(f"LIVE_GATE FAIL: no status polls in the last {args.hours} h; run `make live`")
        sys.exit(1)
    start, end = session["start"], session["end"]
    e2e = json.loads(ch.query(e2e_sql(start, end)).strip())
    pipeline = json.loads(ch.query(pipeline_sql(start, end)).strip())
    dead = int(ch.query(dlq_sql(start, end)).strip())
    replay_ok = ch.query(REPLAY_SQL).strip() not in ("", "0")

    checks = verdict(session, e2e, pipeline, replay_ok)
    uptime = int(session["minutes_with_polls"]) / max(int(session["minutes"]), 1)
    print(
        f"LIVE_GATE session {start} -> {end} ({session['minutes']} min, uptime {uptime:.2%}) "
        f"dead_letters={dead}"
    )
    for name, row in (("end-to-end (createdAt -> ClickHouse)", e2e), ("pipeline", pipeline)):
        n = int(row["n"])
        stats = (
            "no samples"
            if n == 0
            else (
                f"p50 {float(row['p50_s']):.2f} s, p95 {float(row['p95_s']):.2f} s, "
                f"max {float(row['max_s']):.2f} s"
            )
        )
        print(f"  {name}: n={n} {stats}")
    for name, passed in checks.items():
        print(f"  {'PASS' if passed else 'FAIL'} {name}")
    if not all(checks.values()):
        sys.exit(1)


if __name__ == "__main__":
    main()
