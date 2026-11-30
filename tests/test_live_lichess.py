import asyncio
import itertools
import time

import httpx
import pytest

from live.lichess import FairUseClient, RateLimitedError, backoff_delays


def make_client(handler: httpx.MockTransport, wait_s: float = 60.0) -> FairUseClient:
    http = httpx.AsyncClient(base_url="https://lichess.test", transport=handler)
    return FairUseClient(http, rate_limit_wait_s=wait_s)


def test_requests_run_one_at_a_time() -> None:
    in_flight = 0
    peak = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal in_flight, peak
        in_flight += 1
        peak = max(peak, in_flight)
        await asyncio.sleep(0.01)
        in_flight -= 1
        return httpx.Response(200, json={"ok": True})

    async def run() -> None:
        client = make_client(httpx.MockTransport(handler))
        await asyncio.gather(*(client.get_json("/api/x") for _ in range(5)))

    asyncio.run(run())
    assert peak == 1


def test_429_pauses_every_caller() -> None:
    responses = iter([httpx.Response(429), httpx.Response(200, json={"ok": True})])

    async def handler(request: httpx.Request) -> httpx.Response:
        return next(responses)

    async def run() -> float:
        client = make_client(httpx.MockTransport(handler), wait_s=0.2)
        with pytest.raises(RateLimitedError):
            await client.get_json("/api/first")
        assert client.rate_limited == 1
        t = time.monotonic()
        await client.get_json("/api/second")  # a different call still waits out the pause
        return time.monotonic() - t

    assert asyncio.run(run()) >= 0.18


def test_stream_yields_ndjson_events() -> None:
    body = b'{"id":"aaaaaaaa"}\n\n{"id":"bbbbbbbb"}\n'

    async def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["accept"] == "application/x-ndjson"
        return httpx.Response(200, content=body)

    async def run() -> list[str]:
        client = make_client(httpx.MockTransport(handler))
        async with client.stream("POST", "/api/stream/games-by-users", body="a,b") as events:
            return [e["id"] async for e in events]

    assert asyncio.run(run()) == ["aaaaaaaa", "bbbbbbbb"]


def test_backoff_doubles_and_caps() -> None:
    assert list(itertools.islice(backoff_delays(1, 8), 6)) == [1, 2, 4, 8, 8, 8]
