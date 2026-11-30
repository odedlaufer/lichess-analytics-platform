"""The live DDL covers every topic the collectors publish, and maps statuses like Lichess does."""

import re
from collections import Counter
from pathlib import Path

from live.topics import TOPICS

DDL = Path("clickhouse/ddl/006_live.sql").read_text()


def test_every_topic_has_a_kafka_table_with_a_view() -> None:
    consumed = set(re.findall(r"kafka_topic_list = '([^']+)'", DDL))
    assert consumed == {t.name for t in TOPICS}
    for table in re.findall(r"TABLE IF NOT EXISTS (live\.kafka_\w+)", DDL):
        assert f"FROM {table};" in DDL, f"no materialized view reads {table}"


def test_kafka_tables_flush_every_second_and_read_raw_json() -> None:
    engines = re.findall(r"ENGINE = Kafka SETTINGS (.*?);", DDL, flags=re.DOTALL)
    assert engines
    for settings in engines:
        assert "kafka_format = 'JSONAsString'" in settings
        assert "kafka_flush_interval_ms = 1000" in settings


def test_every_kafka_table_has_its_own_consumer_group() -> None:
    """Tables sharing a group would trigger rebalances across each other."""
    groups = re.findall(r"kafka_group_name = '([^']+)'", DDL)
    assert len(groups) == len(re.findall(r"ENGINE = Kafka", DDL))
    assert [g for g, n in Counter(groups).items() if n > 1] == []


def test_termination_mapping_follows_lichess_pgn_dump() -> None:
    # lila modules/game/src/main/PgnDump.scala
    for status, label in [
        ("IN ('aborted', 'noStart')", "Abandoned"),
        ("IN ('timeout', 'outoftime')", "Time forfeit"),
        ("= 'insufficientMaterialClaim'", "Insufficient material"),
        ("= 'cheat'", "Rules infraction"),
        ("= 'unknownFinish'", "Unknown"),
    ]:
        assert f"status {status}, '{label}'" in DDL


def test_live_rows_enter_the_fact_as_version_1_rated_standard_finished() -> None:
    view = DDL[DDL.index("live.mv_details_to_fct") :]
    view = view[: view.index(";")]
    assert "toUInt8(1) AS version" in view
    assert "'live' AS source" in view
    assert "WHERE rated AND variant = 'standard'" in view
    assert "NOT IN ('created', 'started', 'aborted')" in view
