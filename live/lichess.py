"""Fair-use Lichess HTTP client shared by every collector (FR-LV6).

Lichess asks API users to make one request at a time and, after an HTTP 429, to wait a full
minute before any further request. Here:
- short requests go through one global lock, so they are strictly one at a time;
- a 429 pauses *every* caller for RATE_LIMIT_WAIT_S (not just the one that got it);
- long-lived streams (games-by-users, TV feed) take the lock only to open, one connection per
  stream type, and reconnect with capped exponential backoff.
"""

import asyncio
import json
import time
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager
from typing import Any

import httpx

BASE_URL = "https://lichess.org"
USER_AGENT = "lichess-analytics-platform (portfolio; github.com/odedlaufer)"
RATE_LIMIT_WAIT_S = 60.0


class RateLimitedError(RuntimeError):
    """Lichess answered 429; every caller is paused."""


def backoff_delays(base_s: float = 1.0, cap_s: float = 60.0) -> Iterator[float]:
    """1, 2, 4, ... seconds, capped: reconnect delays for streams."""
    delay = base_s
    while True:
        yield delay
        delay = min(delay * 2, cap_s)


class FairUseClient:
    def __init__(
        self,
        http: httpx.AsyncClient,
        rate_limit_wait_s: float = RATE_LIMIT_WAIT_S,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.http = http
        self.rate_limit_wait_s = rate_limit_wait_s
        self.clock = clock
        self._lock = asyncio.Lock()
        self._resume_at = 0.0
        self.rate_limited = 0  # 429s seen (collector metric)

    @classmethod
    def create(cls) -> "FairUseClient":
        http = httpx.AsyncClient(
            base_url=BASE_URL,
            headers={"User-Agent": USER_AGENT},
            timeout=httpx.Timeout(30.0, read=None),  # streams can be quiet for long
        )
        return cls(http)

    async def _wait_if_paused(self) -> None:
        delay = self._resume_at - self.clock()
        if delay > 0:
            await asyncio.sleep(delay)

    def _check(self, resp: httpx.Response) -> None:
        if resp.status_code == 429:
            self.rate_limited += 1
            self._resume_at = self.clock() + self.rate_limit_wait_s
            raise RateLimitedError(f"429 on {resp.request.url.path}; pausing all calls")
        resp.raise_for_status()

    async def get_json(self, path: str, params: dict[str, str] | None = None) -> Any:
        async with self._lock:
            await self._wait_if_paused()
            resp = await self.http.get(path, params=params, headers={"Accept": "application/json"})
            self._check(resp)
            return resp.json()

    async def post_ndjson(self, path: str, body: str) -> list[dict[str, Any]]:
        async with self._lock:
            await self._wait_if_paused()
            resp = await self.http.post(
                path, content=body, headers={"Accept": "application/x-ndjson"}
            )
            self._check(resp)
            return [json.loads(line) for line in resp.text.splitlines() if line.strip()]

    @asynccontextmanager
    async def stream(
        self, method: str, path: str, body: str | None = None
    ) -> AsyncIterator[AsyncIterator[dict[str, Any]]]:
        """Open a long-lived ND-JSON stream (the lock is held only while connecting)."""
        async with self._lock:
            await self._wait_if_paused()
            req = self.http.build_request(
                method, path, content=body, headers={"Accept": "application/x-ndjson"}
            )
            resp = await self.http.send(req, stream=True)
            try:
                self._check(resp)
            except Exception:
                await resp.aclose()
                raise
        try:

            async def lines() -> AsyncIterator[dict[str, Any]]:
                async for line in resp.aiter_lines():
                    if line.strip():
                        yield json.loads(line)

            yield lines()
        finally:
            await resp.aclose()
