from tools.live_gate import MIN_SAMPLES, e2e_sql, verdict

SESSION = {
    "start": "2026-11-30 12:00:00.000",
    "end": "2026-11-30 18:00:00.000",
    "minutes": 361,
    "minutes_with_polls": 361,
}
FAST = {"n": 120, "p50_s": 1.1, "p95_s": 2.4, "max_s": 4.0}


def test_all_pass_on_a_good_window() -> None:
    assert all(verdict(SESSION, FAST, FAST, replay_ok=True).values())


def test_too_few_samples_fail_even_when_fast() -> None:
    checks = verdict(SESSION, {**FAST, "n": MIN_SAMPLES - 1}, FAST, replay_ok=True)
    assert not checks[f"end-to-end samples >= {MIN_SAMPLES}"]


def test_slow_p95_or_gaps_or_failed_replay_fail() -> None:
    assert not all(verdict(SESSION, {**FAST, "p95_s": 5.0}, FAST, True).values())
    assert not all(verdict({**SESSION, "minutes_with_polls": 350}, FAST, FAST, True).values())
    assert not all(verdict(SESSION, FAST, FAST, replay_ok=False).values())


def test_latency_uses_first_observation_of_games_created_in_the_session() -> None:
    sql = e2e_sql("2026-11-30 12:00:00.000", "2026-11-30 18:00:00.000")
    assert "min(ingested_at)" in sql
    assert "GROUP BY game_id" in sql
    assert "+ INTERVAL 30 SECOND" in sql
    assert "source = 'games_by_users' AND event = 'started'" in sql
