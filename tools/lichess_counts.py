"""Lichess's published game count per month (database.lichess.org, standard games table).

Parses each table row that links a `lichess_db_standard_rated_YYYY-MM.pgn.zst` file and takes
the row's game count (the cell that is only digits and commas). One request.
"""

import re

import httpx

from ingest.download import USER_AGENT

URL = "https://database.lichess.org/"
ROW = re.compile(r"<tr\b.*?</tr>", re.IGNORECASE | re.DOTALL)
MONTH = re.compile(r"lichess_db_standard_rated_(\d{4}-\d{2})\.pgn\.zst")
CELL = re.compile(r"<td\b[^>]*>\s*([\d,]+)\s*</td>", re.IGNORECASE)


def parse_counts(html: str) -> dict[str, int]:
    counts: dict[str, int] = {}
    for row in ROW.findall(html):
        month = MONTH.search(row)
        numbers = [int(c.replace(",", "")) for c in CELL.findall(row)]
        if month and numbers:
            counts[month.group(1)] = max(numbers)
    return counts


def fetch_counts() -> dict[str, int]:
    resp = httpx.get(URL, headers={"User-Agent": USER_AGENT}, timeout=60, follow_redirects=True)
    resp.raise_for_status()
    return parse_counts(resp.text)
