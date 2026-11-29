from pathlib import Path

import pytest

from warehouse.load import insert_sql, loaded_count_sql, silver_count_sql, target_columns


def test_insert_selects_one_month_as_dump_version_2() -> None:
    sql = insert_sql("2016-01")
    assert sql.startswith("INSERT INTO core.fct_games (game_id, month, played_at,")
    assert "WHERE month = '2016-01'" in sql
    assert "'dump' AS source" in sql
    assert "toUInt8(2) AS version" in sql


def test_counts_compare_the_same_month() -> None:
    assert "WHERE month = '2016-01'" in silver_count_sql("2016-01")
    assert "FINAL" in loaded_count_sql("2016-01")
    assert "source = 'dump'" in loaded_count_sql("2016-01")


def test_month_is_validated_before_reaching_sql() -> None:
    with pytest.raises(ValueError, match="YYYY-MM"):
        insert_sql("2016-01'; DROP TABLE x; --")


def test_target_columns_match_the_fact_table_except_loaded_at() -> None:
    ddl = Path("clickhouse/ddl/004_core.sql").read_text()
    body = ddl[ddl.index("core.fct_games") :]
    body = body[body.index("(") + 1 : body.index("ENGINE")]
    table = [
        line.split()[0]
        for line in body.splitlines()
        if line.strip() and not line.strip().startswith(("--", ")"))
    ]
    assert target_columns() == [c for c in table if c != "loaded_at"]
