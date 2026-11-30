"""Run the live collectors (FR-LV2 to FR-LV5): `make live` (Ctrl+C stops cleanly).

make live              # until stopped
make live MINUTES=360  # a capture window (PRD default: 6 h)
"""

import argparse
import asyncio
import contextlib
import json
from datetime import UTC, datetime, timedelta

from live.collectors import (
    Collector,
    Enricher,
    GamesByUsers,
    StatusPoller,
    TvFeed,
    report_metrics,
)
from live.lichess import FairUseClient
from live.producer import Publisher
from live.tracked import ids_by_best_rank, load, tracked_file, unique_ids

MAX_TRACKED_AGE = timedelta(hours=36)


async def print_progress(collectors: list[Collector], every_s: float = 60.0) -> None:
    started = datetime.now(UTC)
    while True:
        await asyncio.sleep(every_s)
        mins = (datetime.now(UTC) - started).total_seconds() / 60
        parts = [f"{c.name}={c.messages}/{c.dead_letters}dlq/{c.reconnects}rc" for c in collectors]
        print(f"LIVE {mins:.0f} min " + " ".join(parts), flush=True)


async def run(minutes: float | None) -> None:
    path = tracked_file()
    if not path.exists():
        raise SystemExit(f"{path} missing: run `make live-tracked` first")
    refreshed = datetime.fromisoformat(json.loads(path.read_text())["refreshed_at"])
    if datetime.now(UTC) - refreshed > MAX_TRACKED_AGE:
        raise SystemExit(
            f"tracked players are from {refreshed:%Y-%m-%d %H:%M}: run `make live-tracked`"
        )
    players = load(path)

    client = FairUseClient.create()
    publisher = Publisher.from_env()
    finished: asyncio.Queue[str] = asyncio.Queue()
    collectors: list[Collector] = [
        StatusPoller(client, publisher, unique_ids(players), finished),
        GamesByUsers(client, publisher, ids_by_best_rank(players), finished),
        Enricher(client, publisher, finished),
        TvFeed(client, publisher),
    ]
    tasks = [asyncio.create_task(c.run(), name=c.name) for c in collectors]
    tasks += [
        asyncio.create_task(report_metrics(collectors, publisher), name="metrics"),
        asyncio.create_task(print_progress(collectors), name="progress"),
    ]
    print(
        f"LIVE started: {len(unique_ids(players))} tracked players, "
        f"{'until stopped' if minutes is None else f'{minutes:g} min'}",
        flush=True,
    )
    try:
        done, _ = await asyncio.wait(
            tasks,
            timeout=None if minutes is None else minutes * 60,
            return_when=asyncio.FIRST_EXCEPTION,
        )
        for task in done:
            if task.exception():
                raise RuntimeError(f"collector {task.get_name()} crashed") from task.exception()
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        undelivered = publisher.flush()
        await client.http.aclose()
        summary = " ".join(f"{c.name}={c.messages}" for c in collectors)
        print(f"LIVE stopped: {summary} dlq={publisher.dead} undelivered={undelivered}", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--minutes", type=float, default=None)
    args = parser.parse_args()
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(run(args.minutes))


if __name__ == "__main__":
    main()
