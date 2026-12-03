import hashlib
import random
import threading
import time
from pathlib import Path

import httpx
import pytest

from ingest.slicer import HttpSource, Slicer
from tests.test_slicer import MONTH, Sink, make_month, pzstd

DATA = random.Random(7).randbytes(1_000_003)


def server(fail_at: int | None = None) -> tuple[httpx.MockTransport, list[str]]:
    seen: list[str] = []
    lock = threading.Lock()

    def handle(request: httpx.Request) -> httpx.Response:
        if request.method == "HEAD":
            return httpx.Response(200, headers={"content-length": str(len(DATA))})
        rng = request.headers.get("range")
        with lock:
            seen.append(rng or "")
        if rng is None:
            return httpx.Response(200, content=DATA)
        start_s, end_s = rng.removeprefix("bytes=").split("-")
        start = int(start_s)
        end = int(end_s) if end_s else len(DATA) - 1
        if fail_at is not None and start == fail_at:
            return httpx.Response(206, content=DATA[start : start + 10])  # cut short
        time.sleep(random.random() / 200)  # finish out of order
        return httpx.Response(206, content=DATA[start : end + 1])

    return httpx.MockTransport(handle), seen


@pytest.mark.parametrize("connections", [1, 2, 4])
def test_every_byte_in_order_from_any_offset(connections: int) -> None:
    transport, seen = server()
    src = HttpSource("https://x/f.zst", connections, block_bytes=65_536, transport=transport)
    assert b"".join(src.open(0)) == DATA
    assert b"".join(src.open(300_001)) == DATA[300_001:]
    if connections > 1:
        assert "bytes=0-65535" in seen
        assert f"bytes=983040-{len(DATA) - 1}" in seen  # the last block is short


def test_a_short_range_raises_so_the_slicer_restarts() -> None:
    transport, _ = server(fail_at=131_072)
    src = HttpSource("https://x/f.zst", 4, block_bytes=65_536, transport=transport)
    blocks = src.open(0)
    assert next(blocks) + next(blocks) == DATA[:131_072]  # the blocks before the bad one
    with pytest.raises(httpx.RemoteProtocolError, match="range 131072-196607: received 10 bytes"):
        next(blocks)


def test_at_most_a_few_blocks_are_fetched_ahead_of_the_reader() -> None:
    transport, seen = server()
    src = HttpSource("https://x/f.zst", 4, block_bytes=65_536, transport=transport)
    blocks = src.open(0)
    next(blocks)
    time.sleep(0.2)
    assert len(seen) <= 5  # 4 in flight + the one handed over


def test_the_slicer_rebuilds_the_month_from_parallel_ranges(tmp_path: Path) -> None:
    raw = make_month()
    data = pzstd(raw)

    def handle(request: httpx.Request) -> httpx.Response:
        if request.method == "HEAD":
            return httpx.Response(200, headers={"content-length": str(len(data))})
        start_s, end_s = request.headers["range"].removeprefix("bytes=").split("-")
        return httpx.Response(206, content=data[int(start_s) : int(end_s) + 1])

    src = HttpSource("https://x/f.zst", 4, block_bytes=4_096, transport=httpx.MockTransport(handle))
    sink = Sink()
    s = Slicer(MONTH, src, sink, tmp_path, chunk_bytes=1_500, slice_chunks=3, sleep=lambda s: None,
               ahead=100)  # fmt: skip
    manifest = s.run(hashlib.sha256(data).hexdigest())
    assert sink.reassemble() == raw
    assert manifest["sha256_verified"] is True
    assert manifest["games_total"] == 400
