from spark.jobs.maintenance import zorder_is_current

M = "2016-01"
ZORDER = ("OPTIMIZE", {"predicate": "[\"(month = '2016-01')\"]", "zOrderBy": '["played_at","eco"]'})
WRITE_M = ("WRITE", {"mode": "Overwrite", "predicate": "[\"(month = '2016-01')\"]"})
WRITE_OTHER = ("WRITE", {"mode": "Overwrite", "predicate": "[\"(month = '2017-04')\"]"})
APPEND = ("WRITE", {"mode": "Append"})
COMPACT_M = ("OPTIMIZE", {"predicate": "[\"(month = '2016-01')\"]", "zOrderBy": "[]"})
VACUUM: tuple[str, dict[str, str]] = ("VACUUM END", {})
ZORDER_UNQUOTED = ("OPTIMIZE", {"predicate": '["(month#12 = 2016-01)"]', "zOrderBy": '["eco"]'})


def test_zorder_is_last_change() -> None:
    assert zorder_is_current([ZORDER, WRITE_M], M)


def test_write_to_month_after_zorder() -> None:
    assert not zorder_is_current([WRITE_M, ZORDER], M)


def test_other_month_write_and_vacuum_are_ignored() -> None:
    assert zorder_is_current([VACUUM, WRITE_OTHER, ZORDER, WRITE_M], M)


def test_unscoped_append_invalidates() -> None:
    assert not zorder_is_current([APPEND, ZORDER], M)


def test_compaction_is_not_zorder() -> None:
    assert not zorder_is_current([COMPACT_M, WRITE_M], M)


def test_unquoted_optimize_predicate_matches() -> None:
    assert zorder_is_current([ZORDER_UNQUOTED, WRITE_M], M)


def test_longer_date_is_not_the_month() -> None:
    other_day = ("OPTIMIZE", {"predicate": '["(day = 2016-01-15)"]', "zOrderBy": '["eco"]'})
    assert not zorder_is_current([other_day, WRITE_M], M)


def test_never_optimized() -> None:
    assert not zorder_is_current([WRITE_M], M)
