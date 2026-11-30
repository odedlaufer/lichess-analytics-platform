from tools.replay_test import MARKER, SCRATCH, checks, live_rows_sql, month_start

GOOD_BEFORE = {"rows": 1000, "games": 1000, "live_rows": 1000, "markers": 1000}
GOOD_AFTER = {"rows": 4770357, "games": 4770357, "live_rows": 0, "markers": 0}


def test_live_rows_go_to_the_scratch_table_as_version_1_with_a_marker() -> None:
    sql = live_rows_sql("2016-01", 1000)
    assert sql.startswith(f"INSERT INTO {SCRATCH} (")
    assert "toUInt8(1) AS version" in sql
    assert "'live' AS source" in sql
    assert f"'{MARKER}' AS termination" in sql
    assert "INSERT INTO core.fct_games " not in sql  # never the real fact table


def test_month_filter_cannot_be_shadowed_by_the_empty_month_alias() -> None:
    sql = live_rows_sql("2016-01", 1000)
    assert "'' AS month" in sql
    assert "WHERE src.month = '2016-01' AND src.game_id IN (" in sql


def test_half_the_sample_comes_from_the_first_evening() -> None:
    sql = live_rows_sql("2016-01", 1000)
    assert "played_at < '2016-01-01' ORDER BY cityHash64(game_id) LIMIT 500" in sql
    assert "played_at >= '2016-01-01' ORDER BY cityHash64(game_id) LIMIT 500" in sql
    assert month_start("2016-01") == "2016-01-01"


def test_all_checks_pass_on_a_clean_replay() -> None:
    assert all(checks(GOOD_BEFORE, GOOD_AFTER, 1000, 4770357, 1000).values())


def test_a_surviving_live_row_or_duplicate_fails() -> None:
    assert not checks(GOOD_BEFORE, {**GOOD_AFTER, "live_rows": 1}, 1000, 4770357, 999)[
        "no live row left"
    ]
    dup = {**GOOD_AFTER, "rows": 4770358}
    assert not checks(GOOD_BEFORE, dup, 1000, 4770357, 1000)["zero duplicates"]
