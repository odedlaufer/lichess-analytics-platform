"""Validated message models for the live path (FR-LV7). Invalid input goes to the DLQ.

Field names follow Lichess's official API spec (lichess-org/api, doc/specs).
"""

from datetime import UTC, date, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

SPEEDS = ("bullet", "blitz", "rapid", "classical")


def ms_to_dt(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=UTC)


class TrackedPlayer(BaseModel):
    """One leaderboard entry (FR-LV1): top 100 per speed (the API's maximum per call)."""

    model_config = ConfigDict(frozen=True)

    tracked_on: date
    speed: Literal["bullet", "blitz", "rapid", "classical"]
    rank: int = Field(ge=1, le=100)
    user_id: str = Field(min_length=1)
    username: str
    rating: int
    title: str | None = None


class UserStatus(BaseModel):
    """One row of /api/users/status?withGameIds=true (FR-LV3)."""

    user_id: str = Field(min_length=1, alias="id")
    online: bool = False
    playing: bool = False
    streaming: bool = False
    playing_id: str | None = Field(default=None, alias="playingId")
    polled_at: datetime

    model_config = ConfigDict(populate_by_name=True)


class StreamPlayer(BaseModel):
    user_id: str | None = Field(default=None, alias="userId")
    rating: int | None = None
    provisional: bool = False


class StreamPlayers(BaseModel):
    white: StreamPlayer
    black: StreamPlayer


class StreamClock(BaseModel):
    initial: int
    increment: int


class StreamGame(BaseModel):
    """One event of /api/stream/games-by-users (GameStreamGame). statusName 'started' = start."""

    id: str = Field(min_length=8, max_length=8)
    rated: bool = False
    variant: str = "standard"
    speed: str
    created_at: int = Field(alias="createdAt")
    status_name: str = Field(alias="statusName")
    players: StreamPlayers
    clock: StreamClock | None = None
    winner: Literal["white", "black"] | None = None

    @property
    def is_start(self) -> bool:
        return self.status_name == "started"


class GameEvent(BaseModel):
    """What the collectors publish to lichess.games.started / .finished."""

    game_id: str
    event: Literal["started", "finished"]
    source: Literal["games_by_users", "status_poller"]
    event_time: datetime | None  # Lichess's own time (createdAt for starts); None if unknown
    observed_at: datetime
    speed: str | None = None
    rated: bool | None = None
    white: str | None = None
    black: str | None = None
    white_rating: int | None = None
    black_rating: int | None = None
    status: str | None = None
    winner: Literal["white", "black"] | None = None


class DeadLetter(BaseModel):
    """dlq.lichess: anything that failed validation or a sanity check, with the reason."""

    source: str
    key: str | None
    payload: str
    error: str
    at: datetime


class DetailUser(BaseModel):
    id: str
    name: str | None = None
    title: str | None = None


class DetailPlayer(BaseModel):
    user: DetailUser | None = None  # None for anonymous players and the AI
    rating: int | None = None
    rating_diff: int | None = Field(default=None, alias="ratingDiff")


class DetailPlayers(BaseModel):
    white: DetailPlayer
    black: DetailPlayer


class DetailOpening(BaseModel):
    eco: str
    name: str


class GameDetails(BaseModel):
    """One finished game from /api/games/export/_ids (GameJson), published to games.details."""

    model_config = ConfigDict(populate_by_name=True)

    id: str = Field(min_length=8, max_length=8)
    rated: bool
    variant: str
    speed: str
    created_at: int = Field(alias="createdAt")
    last_move_at: int = Field(alias="lastMoveAt")
    status: str
    players: DetailPlayers
    winner: Literal["white", "black"] | None = None
    opening: DetailOpening | None = None
    clock: StreamClock | None = None
    moves: str | None = None  # space-separated SAN moves (moves=true)


class TvEvent(BaseModel):
    """One TV feed event: a newly featured game or a move in it (no Lichess timestamp)."""

    game_id: str
    kind: Literal["featured", "fen"]
    fen: str
    last_move: str | None = None
    white_clock_s: int | None = None
    black_clock_s: int | None = None
    white: str | None = None
    black: str | None = None
    observed_at: datetime


class CollectorMetrics(BaseModel):
    """Per-collector counters for ops.collector_metrics (OBS-3)."""

    collector: str
    at: datetime
    messages: int
    dead_letters: int
    connections: int
    reconnects: int
    rate_limited: int
