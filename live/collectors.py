"""The four live collectors (FR-LV2 to FR-LV5), sharing one fair-use client and one publisher.

See ADR-016: the status poller covers every tracked player's games; games-by-users is the
real-time path between tracked players; the enricher fetches finished games; the TV feed streams
the featured game's moves.
"""

import asyncio
import json
from collections import deque
from collections.abc import Callable, Iterator, Sequence
from datetime import UTC, datetime
from typing import Any, Protocol

import httpx
from pydantic import ValidationError

from live.lichess import RateLimitedError, backoff_delays
from live.models import (
    CollectorMetrics,
    GameDetails,
    GameEvent,
    StreamGame,
    TvEvent,
    UserStatus,
    ms_to_dt,
)
from live.producer import Publisher

STATUS_TOPIC = "lichess.user.status"
STARTED_TOPIC = "lichess.games.started"
FINISHED_TOPIC = "lichess.games.finished"
DETAILS_TOPIC = "lichess.games.details"
TV_TOPIC = "lichess.tv.moves"
METRICS_TOPIC = "ops.collector_metrics"

STATUS_BATCH = 100  # API maximum (more ids are silently dropped)
STREAM_USERS = 300  # API maximum for games-by-users
EXPORT_BATCH = 300  # API maximum for export/_ids
MAX_REQUEUES = 3


class Client(Protocol):
    rate_limited: int

    async def get_json(self, path: str, params: dict[str, str] | None = None) -> Any: ...
    async def post_ndjson(self, path: str, body: str) -> list[dict[str, Any]]: ...
    def stream(self, method: str, path: str, body: str | None = None) -> Any: ...


def utcnow() -> datetime:
    return datetime.now(UTC)


def chunks(items: Sequence[str], size: int) -> Iterator[list[str]]:
    for i in range(0, len(items), size):
        yield list(items[i : i + size])


class Collector:
    name = "collector"

    def __init__(self, client: Client, publisher: Publisher) -> None:
        self.client = client
        self.publisher = publisher
        self.messages = 0
        self.dead_letters = 0
        self.connections = 0
        self.reconnects = 0

    def publish(self, topic: str, key: str, message: Any) -> None:
        self.publisher.publish(topic, key, message)
        self.messages += 1

    def dead(self, key: str | None, payload: Any, error: str) -> None:
        text = payload if isinstance(payload, str) else json.dumps(payload, default=str)
        self.publisher.dead_letter(self.name, key, text, error)
        self.dead_letters += 1

    async def run(self) -> None:
        raise NotImplementedError

    def metrics(self, at: datetime) -> CollectorMetrics:
        return CollectorMetrics(
            collector=self.name,
            at=at,
            messages=self.messages,
            dead_letters=self.dead_letters,
            connections=self.connections,
            reconnects=self.reconnects,
            rate_limited=self.client.rate_limited,
        )


class StatusPoller(Collector):
    """FR-LV3: statuses every interval; playingId appearing/disappearing = started/finished."""

    name = "status_poller"

    def __init__(
        self,
        client: Client,
        publisher: Publisher,
        user_ids: Sequence[str],
        finished: "asyncio.Queue[str]",
        interval_s: float = 5.0,
        clock: Callable[[], datetime] = utcnow,
    ) -> None:
        super().__init__(client, publisher)
        self.user_ids = list(user_ids)
        self.finished = finished
        self.interval_s = interval_s
        self.clock = clock
        self.active: set[str] = set()

    async def poll_once(self) -> None:
        now = self.clock()
        current: set[str] = set()
        complete = True  # only a complete poll may declare games finished
        for n, batch in enumerate(chunks(self.user_ids, STATUS_BATCH)):
            params = {"ids": ",".join(batch), "withGameIds": "true"}
            try:
                rows = await self.client.get_json("/api/users/status", params)
            except (httpx.HTTPError, RateLimitedError) as err:
                complete = False
                self.dead(f"batch-{n}", params["ids"], f"status request failed: {err}")
                continue
            if len(rows) != len(batch):
                complete = False
                self.dead(f"batch-{n}", rows, f"{len(batch)} ids sent, {len(rows)} rows back")
            for raw in rows:
                try:
                    status = UserStatus.model_validate({**raw, "polled_at": now})
                except ValidationError as err:
                    self.dead(raw.get("id") if isinstance(raw, dict) else None, raw, str(err))
                    continue
                self.publish(STATUS_TOPIC, status.user_id, status)
                if status.playing_id:
                    current.add(status.playing_id)
        for game_id in sorted(current - self.active):
            self.publish(STARTED_TOPIC, game_id, self._event(game_id, "started", now))
        if complete:
            for game_id in sorted(self.active - current):
                self.publish(FINISHED_TOPIC, game_id, self._event(game_id, "finished", now))
                await self.finished.put(game_id)
            self.active = current
        else:
            self.active |= current

    @staticmethod
    def _event(game_id: str, kind: str, now: datetime) -> GameEvent:
        return GameEvent(
            game_id=game_id,
            event=kind,  # type: ignore[arg-type]
            source="status_poller",
            event_time=None,
            observed_at=now,
        )

    async def run(self) -> None:
        while True:
            await self.poll_once()
            await asyncio.sleep(self.interval_s)


class GamesByUsers(Collector):
    """FR-LV2: real-time starts and finishes of games between tracked players."""

    name = "games_by_users"

    def __init__(
        self,
        client: Client,
        publisher: Publisher,
        user_ids: Sequence[str],
        finished: "asyncio.Queue[str]",
        clock: Callable[[], datetime] = utcnow,
    ) -> None:
        super().__init__(client, publisher)
        self.user_ids = list(user_ids)[:STREAM_USERS]
        self.finished = finished
        self.clock = clock

    def handle(self, raw: dict[str, Any]) -> None:
        try:
            game = StreamGame.model_validate(raw)
        except ValidationError as err:
            self.dead(raw.get("id") if isinstance(raw, dict) else None, raw, str(err))
            return
        if game.variant != "standard":
            return
        event = GameEvent(
            game_id=game.id,
            event="started" if game.is_start else "finished",
            source="games_by_users",
            event_time=ms_to_dt(game.created_at) if game.is_start else None,
            observed_at=self.clock(),
            speed=game.speed,
            rated=game.rated,
            white=game.players.white.user_id,
            black=game.players.black.user_id,
            white_rating=game.players.white.rating,
            black_rating=game.players.black.rating,
            status=game.status_name,
            winner=game.winner,
        )
        if game.is_start:
            self.publish(STARTED_TOPIC, game.id, event)
        else:
            self.publish(FINISHED_TOPIC, game.id, event)
            self.finished.put_nowait(game.id)

    async def run(self) -> None:
        delays = backoff_delays()
        body = ",".join(self.user_ids)
        while True:
            try:
                path = "/api/stream/games-by-users?withCurrentGames=true"
                async with self.client.stream("POST", path, body=body) as events:
                    self.connections += 1
                    delays = backoff_delays()  # connected: reset the backoff
                    async for raw in events:
                        self.handle(raw)
            except (httpx.HTTPError, RateLimitedError):
                pass
            self.reconnects += 1
            await asyncio.sleep(next(delays))


class Enricher(Collector):
    """FR-LV5: full records of finished games, up to 300 per export request."""

    name = "enricher"

    def __init__(
        self,
        client: Client,
        publisher: Publisher,
        finished: "asyncio.Queue[str]",
        flush_s: float = 10.0,
    ) -> None:
        super().__init__(client, publisher)
        self.finished = finished
        self.flush_s = flush_s
        self.done: deque[str] = deque(maxlen=50_000)
        self.requeues: dict[str, int] = {}

    async def collect_batch(self) -> list[str]:
        """Wait for the first id, then gather more until EXPORT_BATCH or flush_s."""
        batch = [await self.finished.get()]
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.flush_s
        while len(batch) < EXPORT_BATCH:
            remaining = deadline - loop.time()
            if remaining <= 0:
                break
            try:
                batch.append(await asyncio.wait_for(self.finished.get(), remaining))
            except TimeoutError:
                break
        seen = set(self.done)
        return list(dict.fromkeys(g for g in batch if g not in seen))

    async def enrich(self, batch: list[str]) -> None:
        if not batch:
            return
        # moves give ply_count in ClickHouse; ongoing games come back delayed by 3 moves
        rows = await self.client.post_ndjson(
            "/api/games/export/_ids?moves=true&opening=true", ",".join(batch)
        )
        for raw in rows:
            try:
                game = GameDetails.model_validate(raw)
            except ValidationError as err:
                self.dead(raw.get("id") if isinstance(raw, dict) else None, raw, str(err))
                continue
            if game.status == "started":  # not over yet (false finish or export delay)
                tries = self.requeues.get(game.id, 0)
                if tries < MAX_REQUEUES:
                    self.requeues[game.id] = tries + 1
                    self.finished.put_nowait(game.id)
                continue
            self.requeues.pop(game.id, None)
            self.done.append(game.id)
            if game.variant == "standard":
                self.publish(DETAILS_TOPIC, game.id, game)

    async def run(self) -> None:
        while True:
            batch = await self.collect_batch()
            try:
                await self.enrich(batch)
            except (httpx.HTTPError, RateLimitedError) as err:
                for game_id in batch:
                    self.finished.put_nowait(game_id)
                self.dead(None, batch, f"export failed, requeued: {err}")
                await asyncio.sleep(self.flush_s)


class TvFeed(Collector):
    """FR-LV4: moves of the featured TV game."""

    name = "tv_feed"

    def __init__(
        self, client: Client, publisher: Publisher, clock: Callable[[], datetime] = utcnow
    ) -> None:
        super().__init__(client, publisher)
        self.clock = clock
        self.game_id: str | None = None

    def handle(self, raw: dict[str, Any]) -> None:
        try:
            kind, data = raw["t"], raw["d"]
            if kind == "featured":
                self.game_id = data["id"]
                names = {p["color"]: p.get("user", {}).get("id") for p in data.get("players", [])}
                event = TvEvent(
                    game_id=data["id"],
                    kind="featured",
                    fen=data["fen"],
                    white=names.get("white"),
                    black=names.get("black"),
                    observed_at=self.clock(),
                )
            elif kind == "fen":
                if self.game_id is None:
                    return  # a move before any featured game: nothing to attach it to
                event = TvEvent(
                    game_id=self.game_id,
                    kind="fen",
                    fen=data["fen"],
                    last_move=data.get("lm"),
                    white_clock_s=data.get("wc"),
                    black_clock_s=data.get("bc"),
                    observed_at=self.clock(),
                )
            else:
                return
        except (KeyError, TypeError, ValidationError) as err:
            self.dead(self.game_id, raw, f"tv event: {err!r}")
            return
        self.publish(TV_TOPIC, event.game_id, event)

    async def run(self) -> None:
        delays = backoff_delays()
        while True:
            try:
                async with self.client.stream("GET", "/api/tv/feed") as events:
                    self.connections += 1
                    delays = backoff_delays()
                    async for raw in events:
                        self.handle(raw)
            except (httpx.HTTPError, RateLimitedError):
                pass
            self.reconnects += 1
            await asyncio.sleep(next(delays))


async def report_metrics(
    collectors: Sequence[Collector], publisher: Publisher, every_s: float = 60.0
) -> None:
    """OBS-3: one ops.collector_metrics message per collector per interval."""
    while True:
        await asyncio.sleep(every_s)
        now = utcnow()
        for c in collectors:
            publisher.publish(METRICS_TOPIC, c.name, c.metrics(now))
