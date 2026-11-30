from tools.bi_latency import latency_sql, verdict


def test_only_superset_queries_on_marts_or_core_in_the_window() -> None:
    sql = latency_sql(10)
    assert "user = 'superset_ro'" in sql
    assert "type = 'QueryFinish'" in sql
    assert "INTERVAL 10 MINUTE" in sql
    assert "hasAny(databases, ['marts', 'core'])" in sql
    assert "quantileExact(0.95)" in sql


def test_gate_passes_under_two_seconds() -> None:
    assert verdict({"queries": 40, "p95_s": 0.8})[0]
    assert not verdict({"queries": 40, "p95_s": 2.0})[0]


def test_no_queries_is_a_failure_not_a_pass() -> None:
    ok, why = verdict({"queries": 0, "p95_s": 0})
    assert not ok
    assert "force-refresh" in why
