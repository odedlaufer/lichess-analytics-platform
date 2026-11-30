"""Shared rating rules for the marts (one definition, unit-tested through rating_band_outcomes)."""

from sqlglot import exp
from sqlmesh import macro


@macro()
def rating_band(evaluator: object, elo: exp.Expression) -> str:
    """200-point bands, open at both ends: '0-999', '1000-1199', ..., '2200-2399', '2400+'.

    Labels sort correctly as text (charts sort categories by name).
    """
    e = elo.sql(dialect="clickhouse")
    lower = f"intDiv({e}, 200) * 200"
    return (
        f"CASE WHEN {e} IS NULL THEN 'unknown' "
        f"WHEN {e} < 1000 THEN '0-999' "
        f"WHEN {e} >= 2400 THEN '2400+' "
        f"ELSE concat(toString({lower}), '-', toString({lower} + 199)) END"
    )


@macro()
def rating_gap_bucket(evaluator: object, white: exp.Expression, black: exp.Expression) -> str:
    """White minus Black in 100-point buckets labelled by their lower edge, clamped to -500..400.

    -100 means a gap from -100 to -1; -500 means -401 or less; 400 means 400 or more.
    """
    w, b = white.sql(dialect="clickhouse"), black.sql(dialect="clickhouse")
    return (
        f"toInt32(least(greatest(floor((toInt32({w}) - toInt32({b})) / 100), -5), 4) * 100)"
    )
