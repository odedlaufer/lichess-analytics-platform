"""Daily tracked-player refresh (FR-LV1): top 100 per speed from the Lichess leaderboards.

The API returns at most 100 players per leaderboard (official spec), so the PRD's "top 200 per
speed" is 100 here (ADR-016). Players are published to lichess.tracked_players (history in
ClickHouse) and written to data/live/tracked.json, which the collectors read at start-up.

    make live-tracked
"""

import asyncio
import json
import os
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from live.lichess import FairUseClient
from live.models import SPEEDS, TrackedPlayer
from live.producer import Publisher

TOPIC = "lichess.tracked_players"
TOP_N = 100


def parse_leaderboard(speed: str, payload: dict[str, Any], on: date) -> list[TrackedPlayer]:
    players = []
    for rank, user in enumerate(payload["users"], start=1):
        players.append(
            TrackedPlayer(
                tracked_on=on,
                speed=speed,  # type: ignore[arg-type]
                rank=rank,
                user_id=user["id"],
                username=user.get("username", user["id"]),
                rating=user["perfs"][speed]["rating"],
                title=user.get("title"),
            )
        )
    return players


def unique_ids(players: list[TrackedPlayer]) -> list[str]:
    """User ids in leaderboard order, each once (a player can top several speeds)."""
    return list(dict.fromkeys(p.user_id for p in players))


def ids_by_best_rank(players: list[TrackedPlayer]) -> list[str]:
    """Unique ids ordered by each player's best rank on any leaderboard (ties: input order)."""
    best: dict[str, int] = {}
    for p in players:
        best[p.user_id] = min(best.get(p.user_id, p.rank), p.rank)
    return sorted(best, key=lambda uid: best[uid])


async def fetch(client: FairUseClient, on: date) -> list[TrackedPlayer]:
    players: list[TrackedPlayer] = []
    for speed in SPEEDS:
        payload = await client.get_json(f"/api/player/top/{TOP_N}/{speed}")
        players.extend(parse_leaderboard(speed, payload, on))
    return players


def tracked_file() -> Path:
    return Path(os.environ.get("DATA_DIR", "data")) / "live" / "tracked.json"


def save(players: list[TrackedPlayer], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            {
                "refreshed_at": datetime.now(UTC).isoformat(),
                "players": [p.model_dump(mode="json") for p in players],
            },
            indent=1,
        )
    )


def load(path: Path) -> list[TrackedPlayer]:
    data = json.loads(path.read_text())
    return [TrackedPlayer.model_validate(p) for p in data["players"]]


async def refresh() -> list[TrackedPlayer]:
    client = FairUseClient.create()
    try:
        players = await fetch(client, datetime.now(UTC).date())
    finally:
        await client.http.aclose()
    publisher = Publisher.from_env()
    for p in players:
        publisher.publish(TOPIC, p.user_id, p)
    undelivered = publisher.flush()
    if undelivered:
        raise RuntimeError(f"{undelivered} tracked-player messages not delivered to Kafka")
    save(players, tracked_file())
    return players


def main() -> None:
    players = asyncio.run(refresh())
    by_speed = {s: sum(1 for p in players if p.speed == s) for s in SPEEDS}
    print(
        f"TRACKED players={len(players)} unique={len(unique_ids(players))} "
        f"by_speed={by_speed} file={tracked_file()}"
    )


if __name__ == "__main__":
    main()
