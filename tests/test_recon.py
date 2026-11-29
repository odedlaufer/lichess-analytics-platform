from tools.lichess_counts import parse_counts
from tools.recon_report import month_row

HTML = """
<table><tr><th>Month</th><th>Size</th><th>Games</th></tr>
<tr><td>2016 - January</td><td class="right">872 MB</td><td class="right">4,770,357</td>
<td><a href="standard/lichess_db_standard_rated_2016-01.pgn.zst">.pgn.zst</a></td></tr>
<tr><td>2013 - January</td><td>17.8 MB</td><td>121,332</td>
<td><a href="https://database.lichess.org/standard/lichess_db_standard_rated_2013-01.pgn.zst">x</a></td></tr>
<tr><td>2016 - January</td><td>3.52 MB</td><td>55,123</td>
<td><a href="atomic/lichess_db_atomic_rated_2016-01.pgn.zst">x</a></td></tr>
</table>
"""


def test_parse_standard_rows_only() -> None:
    assert parse_counts(HTML) == {"2016-01": 4_770_357, "2013-01": 121_332}


def stage(actual: int, quarantined: int = 0, reconciled: bool = True) -> dict[str, object]:
    return {"actual": actual, "quarantined": quarantined, "reconciled": reconciled}


def test_month_ok_when_all_stages_reconcile_and_match_lichess() -> None:
    r = month_row("2013-01", {"source": stage(10), "bronze": stage(10), "silver": stage(9, 1)}, 10)
    assert r["reconciled"]
    assert r["matches_lichess"]


def test_clickhouse_required_only_when_asked() -> None:
    lake = {"source": stage(10), "bronze": stage(10), "silver": stage(10)}
    assert month_row("m", lake, 10)["reconciled"]
    assert not month_row("m", lake, 10, require_clickhouse=True)["reconciled"]
    full = {**lake, "clickhouse": stage(10)}
    assert month_row("m", full, 10, require_clickhouse=True)["reconciled"]


def test_missing_stage_or_lichess_mismatch_fails() -> None:
    assert not month_row("m", {"source": stage(10), "bronze": stage(10)}, 10)["reconciled"]
    full = {"source": stage(10), "bronze": stage(10), "silver": stage(10)}
    assert not month_row("m", full, 11)["matches_lichess"]
    assert not month_row("m", full, None)["matches_lichess"]
