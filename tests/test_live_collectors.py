import asyncio
import json
from datetime import UTC, datetime
from typing import Any

from live.collectors import (
    DETAILS_TOPIC,
    FINISHED_TOPIC,
    STARTED_TOPIC,
    STATUS_TOPIC,
    TV_TOPIC,
    Enricher,
    GamesByUsers,
    StatusPoller,
    TvFeed,
    chunks,
)
from live.producer import DLQ_TOPIC, Publisher

NOW = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)


class FakeProducer:
    def __init__(self) -> None:
        self.messages: list[tuple[str, str, dict[str, Any]]] = []

    def produce(self, topic: str, key: bytes, value: bytes) -> None:
        self.messages.append((topic, key.decode(), json.loads(value)))

    def poll(self, timeout: float) -> int:
        return 0

    def flush(self, timeout: float) -> int:
        return 0

    def on(self, topic: str) -> list[tuple[str, dict[str, Any]]]:
        return [(k, v) for t, k, v in self.messages if t == topic]


class FakeClient:
    rate_limited = 0

    def __init__(self, responses: list[Any]) -> None:
        self.responses = responses
        self.calls: list[tuple[str, Any]] = []

    async def get_json(self, path: str, params: dict[str, str] | None = None) -> Any:
        self.calls.append((path, params))
        return self.responses.pop(0)

    async def post_ndjson(self, path: str, body: str) -> list[dict[str, Any]]:
        self.calls.append((path, body))
        result: list[dict[str, Any]] = self.responses.pop(0)
        return result

    def stream(self, method: str, path: str, body: str | None = None) -> Any:
        raise NotImplementedError


def setup(responses: list[Any]) -> tuple[FakeClient, FakeProducer, Publisher]:
    producer = FakeProducer()
    return FakeClient(responses), producer, Publisher(producer)


def test_chunks_respect_the_api_limit() -> None:
    assert [len(c) for c in chunks([str(i) for i in range(250)], 100)] == [100, 100, 50]


def test_status_poller_starts_and_finishes_each_game_once() -> None:
    playing = [
        {"id": "a", "online": True, "playing": True, "playingId": "gameAAAA"},
        {"id": "b", "online": True, "playing": True, "playingId": "gameAAAA"},  # same game
        {"id": "c", "online": False},
    ]
    idle = [{"id": "a", "online": True}, {"id": "b", "online": True}, {"id": "c"}]
    client, producer, pub = setup([playing, idle])

    async def run() -> asyncio.Queue[str]:
        finished: asyncio.Queue[str] = asyncio.Queue()
        poller = StatusPoller(client, pub, ["a", "b", "c"], finished, clock=lambda: NOW)
        await poller.poll_once()
        await poller.poll_once()
        return finished

    finished = asyncio.run(run())
    assert [k for k, _ in producer.on(STARTED_TOPIC)] == ["gameAAAA"]
    assert [k for k, _ in producer.on(FINISHED_TOPIC)] == ["gameAAAA"]
    assert finished.get_nowait() == "gameAAAA"
    assert len(producer.on(STATUS_TOPIC)) == 6
    assert client.calls[0][1]["withGameIds"] == "true"


def test_short_answer_goes_to_dlq_and_never_finishes_a_game() -> None:
    first = [{"id": "a", "playing": True, "playingId": "gameAAAA"}, {"id": "b"}]
    short = [{"id": "b"}]  # 2 ids sent, 1 row back: a's game must not look finished
    client, producer, pub = setup([first, short])

    async def run() -> StatusPoller:
        poller = StatusPoller(client, pub, ["a", "b"], asyncio.Queue(), clock=lambda: NOW)
        await poller.poll_once()
        await poller.poll_once()
        return poller

    poller = asyncio.run(run())
    assert producer.on(FINISHED_TOPIC) == []
    assert poller.active == {"gameAAAA"}
    assert "2 ids sent, 1 rows back" in producer.on(DLQ_TOPIC)[0][1]["error"]


STREAM_START = {
    "id": "tNIsADH0",
    "rated": True,
    "variant": "standard",
    "speed": "blitz",
    "createdAt": 1793058158936,
    "statusName": "started",
    "players": {
        "white": {"userId": "fatima", "rating": 1089},
        "black": {"userId": "iryna", "rating": 1861},
    },
}


def test_games_by_users_routes_starts_finishes_variants_and_garbage() -> None:
    client, producer, pub = setup([])
    finished: asyncio.Queue[str] = asyncio.Queue()
    gbu = GamesByUsers(client, pub, ["fatima", "iryna"], finished, clock=lambda: NOW)
    gbu.handle(STREAM_START)
    gbu.handle({**STREAM_START, "statusName": "mate", "winner": "white"})
    gbu.handle({**STREAM_START, "id": "variant1", "variant": "chess960"})
    gbu.handle({"id": "broken"})
    ((key, started),) = producer.on(STARTED_TOPIC)
    assert (key, started["event_time"]) == ("tNIsADH0", "2026-10-26T23:42:38.936000Z")
    ((_, done),) = producer.on(FINISHED_TOPIC)
    assert (done["status"], done["winner"]) == ("mate", "white")
    assert finished.get_nowait() == "tNIsADH0"
    assert len(producer.on(DLQ_TOPIC)) == 1


def detail(game_id: str, status: str = "mate", variant: str = "standard") -> dict[str, Any]:
    return {
        "id": game_id,
        "rated": True,
        "variant": variant,
        "speed": "blitz",
        "createdAt": 1793058158936,
        "lastMoveAt": 1793058458936,
        "status": status,
        "players": {
            "white": {"user": {"id": "fatima", "name": "Fatima"}, "rating": 1089, "ratingDiff": 7},
            "black": {"user": {"id": "iryna", "name": "Iryna"}, "rating": 1861, "ratingDiff": -7},
        },
        "winner": "white",
        "opening": {"eco": "B90", "name": "Sicilian Defense: Najdorf Variation"},
        "clock": {"initial": 300, "increment": 0},
        "moves": "e4 c5 Nf3",
    }


def test_enricher_publishes_finished_requeues_ongoing_and_skips_variants() -> None:
    rows = [detail("finished"), detail("stillgo1", "started"), detail("variantx", variant="atomic")]
    client, producer, pub = setup([rows])

    async def run() -> asyncio.Queue[str]:
        queue: asyncio.Queue[str] = asyncio.Queue()
        enricher = Enricher(client, pub, queue)
        await enricher.enrich(["finished", "stillgo1", "variantx"])
        return queue

    queue = asyncio.run(run())
    assert [k for k, _ in producer.on(DETAILS_TOPIC)] == ["finished"]
    assert queue.get_nowait() == "stillgo1"
    assert client.calls[0] == (
        "/api/games/export/_ids?moves=true&opening=true",
        "finished,stillgo1,variantx",
    )
    assert producer.on(DETAILS_TOPIC)[0][1]["moves"] == "e4 c5 Nf3"


def test_enricher_batches_until_the_flush_deadline_and_drops_repeats() -> None:
    client, _, pub = setup([])

    async def run() -> list[str]:
        queue: asyncio.Queue[str] = asyncio.Queue()
        for game_id in ["g1", "g2", "g1"]:
            queue.put_nowait(game_id)
        enricher = Enricher(client, pub, queue, flush_s=0.05)
        enricher.done.append("g2")  # already exported
        return await enricher.collect_batch()

    assert asyncio.run(run()) == ["g1"]


def test_tv_feed_attaches_moves_to_the_featured_game() -> None:
    client, producer, pub = setup([])
    tv = TvFeed(client, pub, clock=lambda: NOW)
    tv.handle({"t": "fen", "d": {"fen": "x", "lm": "e2e4", "wc": 60, "bc": 60}})  # no game yet
    tv.handle(
        {
            "t": "featured",
            "d": {
                "id": "uMfNoaRi",
                "fen": "start",
                "players": [
                    {"color": "white", "user": {"id": "heisenberg01"}},
                    {"color": "black", "user": {"id": "bandonioanteras"}},
                ],
            },
        }
    )
    tv.handle({"t": "fen", "d": {"fen": "after", "lm": "e4e5", "wc": 51, "bc": 53}})
    events = producer.on(TV_TOPIC)
    assert [(k, e["kind"]) for k, e in events] == [("uMfNoaRi", "featured"), ("uMfNoaRi", "fen")]
    assert (events[0][1]["white"], events[1][1]["white_clock_s"]) == ("heisenberg01", 51)
