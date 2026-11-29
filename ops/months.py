"""Month helpers, standard library only (importable in the Spark image, which has no httpx)."""

import re

FIRST_MONTH = "2013-01"
MONTH_RE = re.compile(r"^20\d{2}-(0[1-9]|1[0-2])$")


def validate_month(month: str) -> str:
    if not MONTH_RE.match(month) or month < FIRST_MONTH:
        raise ValueError(f"month must be YYYY-MM and >= {FIRST_MONTH}, got {month!r}")
    return month


def months_between(start: str, end: str) -> list[str]:
    y, m = map(int, validate_month(start).split("-"))
    out = []
    while f"{y:04d}-{m:02d}" <= validate_month(end):
        out.append(f"{y:04d}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out
