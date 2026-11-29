"""Estimate a backfill before running it: size per month (HTTP HEAD only), total time, disk.

Rates are measured on this laptop (2016-01, 831 MiB compressed, docs/benchmark.md):
processing (chunk + bronze + silver + annotations + maintenance) ~0.48 s per compressed MiB
plus ~90 s fixed per month (Spark start-ups, preflights); download 3.3-17 MiB/s; the lake
keeps ~1.6x the compressed size (zstd bronze ~1.39x, silver and stats the rest; raw chunks
deleted after bronze; ADR-013).

    uv run python -m tools.plan_backfill 2013-01 2016-12
"""

import argparse
import time

import httpx

from ingest.download import BASE_URL, USER_AGENT, file_name
from tools.probe_annotations import months_between

PROCESS_S_PER_MIB = 0.48
FIXED_S_PER_MONTH = 90.0
DOWNLOAD_MIB_S = (3.3, 17.0)
LAKE_GROWTH = 1.6


def head_size(client: httpx.Client, month: str) -> int:
    resp = client.head(f"{BASE_URL}/{file_name(month)}")
    resp.raise_for_status()
    return int(resp.headers["content-length"])


def fmt_h(seconds: float) -> str:
    return f"{seconds / 3600:.1f} h"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("start")
    parser.add_argument("end")
    args = parser.parse_args()

    sizes: dict[str, float] = {}
    with httpx.Client(headers={"User-Agent": USER_AGENT}, timeout=30, follow_redirects=True) as c:
        for month in months_between(args.start, args.end):
            sizes[month] = head_size(c, month) / 2**20
            time.sleep(0.3)

    for month, mib in sizes.items():
        print(f"{month}  {mib:8.1f} MiB")
    total = sum(sizes.values())
    largest = max(sizes, key=lambda m: sizes[m])
    n = len(sizes)
    process = total * PROCESS_S_PER_MIB + n * FIXED_S_PER_MONTH
    dl_fast, dl_slow = (total / r for r in reversed(DOWNLOAD_MIB_S))
    print(
        f"PLAN months={n} compressed={total / 1024:.1f} GiB "
        f"largest={largest} ({sizes[largest]:.0f} MiB)"
    )
    print(f"PLAN processing ~{fmt_h(process)}; download {fmt_h(dl_fast)} - {fmt_h(dl_slow)}")
    print(
        f"PLAN total ~{fmt_h(process + dl_fast)} - {fmt_h(process + dl_slow)} (one month at a time)"
    )
    print(
        f"PLAN lake growth ~{total * LAKE_GROWTH / 1024:.0f} GiB; "
        f"peak local download {sizes[largest]:.0f} MiB"
    )


if __name__ == "__main__":
    main()
