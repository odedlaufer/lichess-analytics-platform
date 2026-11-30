"""Dashboard latency gate (PRD SLO: Superset chart queries p95 < 2 s over all loaded history).

Reads ClickHouse's own system.query_log: finished queries by the read-only Superset user against
marts or core in the last N minutes. Force-refresh the dashboards first (the refresh button next
to each title): Superset caches results, and a cached chart sends no query.

    make bi-latency MINUTES=10
"""

import argparse
import json
import sys
from typing import Any

from warehouse.load import admin

P95_LIMIT_S = 2.0


def latency_sql(minutes: int) -> str:
    return (
        "SELECT count() AS queries, "
        "round(quantileExact(0.5)(query_duration_ms) / 1000, 3) AS p50_s, "
        "round(quantileExact(0.95)(query_duration_ms) / 1000, 3) AS p95_s, "
        "round(max(query_duration_ms) / 1000, 3) AS max_s "
        "FROM system.query_log "
        f"WHERE type = 'QueryFinish' AND user = 'superset_ro' "
        f"AND event_time > now() - INTERVAL {int(minutes)} MINUTE "
        "AND hasAny(databases, ['marts', 'core']) FORMAT JSONEachRow"
    )


def slowest_sql(minutes: int, n: int = 3) -> str:
    return (
        "SELECT round(query_duration_ms / 1000, 3) AS s, "
        "substring(replaceRegexpAll(query, '\\\\s+', ' '), 1, 140) AS query "
        "FROM system.query_log "
        f"WHERE type = 'QueryFinish' AND user = 'superset_ro' "
        f"AND event_time > now() - INTERVAL {int(minutes)} MINUTE "
        "AND hasAny(databases, ['marts', 'core']) "
        f"ORDER BY query_duration_ms DESC LIMIT {int(n)} FORMAT JSONEachRow"
    )


def verdict(stats: dict[str, Any]) -> tuple[bool, str]:
    if int(stats["queries"]) == 0:
        return False, "no Superset queries found: force-refresh the dashboards, then rerun"
    p95 = float(stats["p95_s"])
    return p95 < P95_LIMIT_S, f"p95 {p95:.3f} s vs limit {P95_LIMIT_S:.1f} s"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--minutes", type=int, default=10)
    args = parser.parse_args()
    ch = admin()
    ch.query("SYSTEM FLUSH LOGS")  # query_log is written in batches
    stats = json.loads(ch.query(latency_sql(args.minutes)).strip())
    ok, why = verdict(stats)
    print("BI_LATENCY " + json.dumps(stats) + f" -> {'PASS' if ok else 'FAIL'} ({why})")
    for line in ch.query(slowest_sql(args.minutes)).splitlines():
        row = json.loads(line)
        print(f"  slowest {row['s']:>6} s  {row['query']}")
    if not ok:
        sys.exit(1)


if __name__ == "__main__":
    main()
