"""Sample the start of a Lichess month with one HTTP Range request (Phase 5 planning).

Downloads the first N MiB of the month's file into memory (nothing is written to disk) and
measures what the disk budget depends on: games per GiB, raw/compressed ratio, the pzstd frame
structure (each data frame is announced by a 4-byte skippable frame holding its size), the share
of games with clocks and evals, and our zstd level-3 chunk size relative to Lichess's.

    make sample-month M=2026-10 MIB=512
"""

import argparse
import json
import struct
import time
from dataclasses import dataclass, field
from typing import Any

import httpx
import zstandard as zstd

from ingest.download import BASE_URL, USER_AGENT, file_name
from ops.months import validate_month

SKIPPABLE_MAGIC = 0x184D2A50
ZSTD_MAGIC = 0xFD2FB528
GAME_START = b"\n[Event "
CHUNK_LEVEL = 3  # the chunker's level


def pzstd_frames(buf: bytes) -> list[tuple[int, int]]:
    """(offset, size) of every complete zstd data frame, read from the skippable size frames."""
    frames, pos = [], 0
    while pos + 12 <= len(buf):
        magic, header_size = struct.unpack_from("<II", buf, pos)
        if magic != SKIPPABLE_MAGIC or header_size != 4:
            break
        (size,) = struct.unpack_from("<I", buf, pos + 8)
        start = pos + 12
        if start + size > len(buf):
            break  # the last frame is cut by the range request
        if struct.unpack_from("<I", buf, start)[0] != ZSTD_MAGIC:
            raise ValueError(f"no zstd frame after the skippable frame at {pos}")
        frames.append((start, size))
        pos = start + size
    return frames


@dataclass
class GameCounter:
    """Counts games (and those with clocks / evals) across text pieces split anywhere."""

    games: int = 0
    with_clock: int = 0
    with_eval: int = 0
    _tail: bytes = field(default=b"", repr=False)

    def _count(self, game: bytes) -> None:
        if game.strip():
            self.games += 1
            self.with_clock += b"[%clk" in game
            self.with_eval += b"[%eval" in game

    def feed(self, text: bytes) -> None:
        parts = (self._tail + text).split(GAME_START)
        for game in parts[:-1]:
            self._count(game)
        self._tail = parts[-1]

    def finish(self) -> None:
        self._count(self._tail)
        self._tail = b""


def fetch_range(month: str, mib: int) -> bytes:
    url = f"{BASE_URL}/{file_name(validate_month(month))}"
    headers = {"User-Agent": USER_AGENT, "Range": f"bytes=0-{mib * 2**20 - 1}"}
    with httpx.Client(timeout=httpx.Timeout(60.0, read=300.0), follow_redirects=True) as c:
        resp = c.get(url, headers=headers)
    if resp.status_code != 206:
        raise RuntimeError(f"expected 206 Partial Content, got {resp.status_code}")
    return resp.content


def measure(buf: bytes, recompress_mib: int = 256) -> dict[str, Any]:
    frames = pzstd_frames(buf)
    if not frames:
        raise RuntimeError("no pzstd frames found (single-frame file?)")
    dctx, cctx = zstd.ZstdDecompressor(), zstd.ZstdCompressor(level=CHUNK_LEVEL)
    counter = GameCounter()
    raw_total = comp_total = 0
    raw_sizes: list[int] = []
    sample_raw = bytearray()
    t_dec = 0.0
    for start, size in frames:
        t = time.monotonic()
        with dctx.stream_reader(buf[start : start + size]) as reader:
            raw = reader.read()
        t_dec += time.monotonic() - t
        raw_sizes.append(len(raw))
        raw_total += len(raw)
        comp_total += size
        counter.feed(raw)
        if len(sample_raw) < recompress_mib * 2**20:
            sample_raw += raw
    counter.finish()
    t = time.monotonic()
    ours = len(cctx.compress(bytes(sample_raw)))
    t_comp = time.monotonic() - t
    sample_frac = len(sample_raw) / raw_total
    return {
        "frames": len(frames),
        "frame_compressed_mib_avg": round(comp_total / len(frames) / 2**20, 2),
        "frame_raw_mib_avg": round(raw_total / len(frames) / 2**20, 2),
        "compressed_mib": round(comp_total / 2**20, 1),
        "raw_mib": round(raw_total / 2**20, 1),
        "raw_over_compressed": round(raw_total / comp_total, 2),
        "games": counter.games,
        "games_per_gib_compressed": round(counter.games / (comp_total / 2**30)),
        "share_with_clock": round(counter.with_clock / counter.games, 4),
        "share_with_eval": round(counter.with_eval / counter.games, 4),
        "chunk_l3_over_source": round(ours / (comp_total * sample_frac), 2),
        "decompress_raw_mib_s": round(raw_total / 2**20 / t_dec),
        "compress_l3_raw_mib_s": round(len(sample_raw) / 2**20 / t_comp),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--month", required=True)
    parser.add_argument("--mib", type=int, default=512)
    parser.add_argument("--file-mib", type=float, default=0, help="full file size, to extrapolate")
    args = parser.parse_args()
    t = time.monotonic()
    buf = fetch_range(args.month, args.mib)
    download_s = time.monotonic() - t
    result = {
        "month": args.month,
        "downloaded_mib": round(len(buf) / 2**20, 1),
        "download_mib_s": round(len(buf) / 2**20 / download_s, 1),
        **measure(buf),
    }
    if args.file_mib:
        result["games_extrapolated"] = round(
            result["games_per_gib_compressed"] * args.file_mib / 1024
        )
    print("SAMPLE " + json.dumps(result))


if __name__ == "__main__":
    main()
