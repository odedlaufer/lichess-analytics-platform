from pathlib import Path

import pytest

from warehouse.load import (
    EVAL_STATS,
    GAMES,
    TABLES,
    TIME_STATS,
    Table,
    insert_sql,
    loaded_count_sql,
    silver_count_sql,
    target_columns,
)


def ddl_columns(ddl_file: str, table: str) -> list[str]:
    ddl = Path(ddl_file).read_text()
    body = ddl[ddl.index(f"TABLE IF NOT EXISTS {table}") :]
    body = body[body.index("(") + 1 : body.index("ENGINE")]
    return [
        line.split()[0]
        for line in body.splitlines()
        if line.strip() and not line.strip().startswith(("--", ")"))
    ]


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
    assert "source" not in loaded_count_sql("2016-01", TIME_STATS)


def test_month_is_validated_before_reaching_sql() -> None:
    with pytest.raises(ValueError, match="YYYY-MM"):
        insert_sql("2016-01'; DROP TABLE x; --")


@pytest.mark.parametrize(
    ("table", "ddl_file"),
    [
        (GAMES, "clickhouse/ddl/004_core.sql"),
        (TIME_STATS, "clickhouse/ddl/005_stats.sql"),
        (EVAL_STATS, "clickhouse/ddl/005_stats.sql"),
    ],
)
def test_loader_columns_match_each_table_except_loaded_at(table: Table, ddl_file: str) -> None:
    assert target_columns(table) == [
        c for c in ddl_columns(ddl_file, table.target) if c != "loaded_at"
    ]


def test_each_table_has_its_own_reconciliation_stage() -> None:
    assert len({t.stage for t in TABLES}) == len(TABLES)
