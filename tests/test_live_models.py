from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from live.models import StreamGame, UserStatus

NOW = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)

# From the official spec example (games-streamGamesOfUsers) and a real /api/users/status row.
STARTED = {
    "id": "tNIsADH0",
    "rated": False,
    "variant": "standard",
    "speed": "blitz",
    "perf": "blitz",
    "createdAt": 1793058158936,
    "status": 20,
    "statusName": "started",
    "players": {
        "white": {"userId": "fatima", "rating": 1089},
        "black": {"userId": "iryna", "rating": 1861},
    },
    "clock": {"initial": 300, "increment": 0},
}
STATUS_ROW = {
    "name": "kenkons",
    "id": "kenkons",
    "online": True,
    "playing": True,
    "playingId": "hVbM6FET",
}


def test_stream_start_and_finish() -> None:
    start = StreamGame.model_validate(STARTED)
    assert start.is_start
    assert start.players.white.user_id == "fatima"
    done = StreamGame.model_validate(
        {**STARTED, "status": 31, "statusName": "resign", "winner": "black"}
    )
    assert not done.is_start
    assert done.winner == "black"


def test_stream_game_rejects_bad_id() -> None:
    with pytest.raises(ValidationError):
        StreamGame.model_validate({**STARTED, "id": "x"})


def test_status_row_with_game_id() -> None:
    row = UserStatus.model_validate({**STATUS_ROW, "polled_at": NOW})
    assert (row.user_id, row.playing, row.playing_id) == ("kenkons", True, "hVbM6FET")
    offline = UserStatus.model_validate({"id": "someone", "polled_at": NOW})
    assert (offline.online, offline.playing_id) == (False, None)
