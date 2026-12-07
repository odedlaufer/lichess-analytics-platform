"""Stream a month from Lichess into the lake slice by slice (Phase 5, FR-DL2, FR-DL4).

Large months (~30 GB compressed, ~95M games) cannot exist on disk whole: downloaded file, raw
chunks and bronze together would peak near 2.8x the compressed size. This slicer reads the HTTP
response frame by frame (Lichess files are pzstd: each zstd data frame is announced by a 4-byte
skippable frame holding its size), splits the games into the usual chunks, and hands them over
one slice at a time:

    raw/{month}/slice-{k:02d}/chunk-{i:05d}.pgn.zst
    raw/{month}/slice-{k:02d}/_manifest.json   written last: the slice is ready
    raw/{month}/slice-{k:02d}/_done            written by the pipeline when the slice is retired
    raw/{month}/_manifest.json                 written after the last slice: all chunks, totals

- Backpressure: slice k starts only when slice k - ahead is done, so at most `ahead` slices
  wait in the lake while the next one downloads.
- One stream per run: slices share it, and the frame a slice is cut in passes to the next slice
  in memory (no byte is downloaded twice).
- Resume: every slice manifest records where the next slice starts (the offset of the frame
  holding its first game, and how many decompressed bytes into that frame the game begins); a
  restart re-reads from there with an HTTP Range request. A broken stream restarts the current
  slice only. Slices are cut only at a game start inside the current frame, so this is exact.
- Integrity: zstd verifies each frame's checksum while decompressing (frames with one are
  counted); the full-file SHA-256 is checked against Lichess's published value when the month
  was read in one pass (a resumed run cannot hash the skipped bytes); the game count is checked
  against Lichess's published count by the reconciliation report either way.

Only the chunk being built is ever on local disk.
"""

import hashlib
import itertools
import json
import logging
import struct
import time
from collections.abc import Callable, Iterator
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

import httpx
import zstandard

from ingest.chunk import GAME_START, NL_GAME_START, ZSTD_LEVEL, count_game_starts

SKIPPABLE_MAGIC = 0x184D2A50
ZSTD_MAGIC = 0xFD2FB528
DEFAULT_CHUNK_BYTES = 256 << 20
DEFAULT_SLICE_CHUNKS = 100  # ~25 GiB raw, ~11-12M games: about the size of 2017-04

log = logging.getLogger(__name__)


class TruncatedStreamError(ConnectionError):
    """The stream ended inside a frame (a dropped connection, not a malformed file)."""


# Failures that restart the current slice: network and decompression. A run gives up only after
# max_outage_s without receiving a single byte (e.g. Wi-Fi or DNS down for 15 min), or after
# max_restarts failures in a row that got no further into the file than the one before (a
# persistent fault, e.g. a truncated file). Waits between attempts: 2, 4, 8 ... 60 s.
DEFAULT_MAX_OUTAGE_S = 15 * 60
DEFAULT_MAX_RESTARTS = 30
RESTARTABLE = (OSError, httpx.TransportError, zstandard.ZstdError)


class ByteSource(Protocol):
    """The month's file as a byte stream from an offset (HTTP Range in production)."""

    def open(self, offset: int) -> Iterator[bytes]: ...


class SliceSink(Protocol):
    def delete_prefix(self, prefix: str) -> int: ...
    def upload_file(self, local: Path, key: str) -> None: ...
    def put_json(self, key: str, obj: dict[str, object]) -> None: ...
    def get_json(self, key: str) -> dict[str, Any] | None: ...
    def exists(self, key: str) -> bool: ...


@dataclass(frozen=True)
class Frame:
    offset: int  # absolute offset of the frame's skippable header in the file
    raw: bytes
    has_checksum: bool


def frames(chunks: Iterator[bytes], base_offset: int) -> Iterator[Frame]:
    """Decompress a pzstd stream frame by frame (whatever the network chunk boundaries)."""
    buf = bytearray()
    pos = base_offset  # absolute offset of buf[0]
    dctx = zstandard.ZstdDecompressor()
    for chunk in chunks:
        buf += chunk
        while len(buf) >= 12:
            magic, header_size, size = struct.unpack_from("<III", buf, 0)
            if magic != SKIPPABLE_MAGIC or header_size != 4:
                raise ValueError(f"no pzstd skippable frame at offset {pos}")
            if len(buf) < 12 + size:
                break
            data = bytes(buf[12 : 12 + size])
            if struct.unpack_from("<I", data, 0)[0] != ZSTD_MAGIC:
                raise ValueError(f"no zstd frame after the skippable frame at offset {pos}")
            has_checksum = bool(data[4] & 0x04)  # Frame_Header_Descriptor: Content_Checksum_flag
            with dctx.stream_reader(data) as reader:
                raw = reader.read()
            yield Frame(pos, raw, has_checksum)
            del buf[: 12 + size]
            pos += 12 + size
    if buf:
        raise TruncatedStreamError(
            f"stream ended inside a frame at offset {pos} ({len(buf)} bytes)"
        )


@dataclass
class SliceInfo:
    slice: int
    start_frame_offset: int
    start_skip_bytes: int
    next_frame_offset: int = 0  # where the next slice starts (0 when this is the last slice)
    next_skip_bytes: int = 0
    games: int = 0
    raw_bytes: int = 0
    chunks: list[dict[str, Any]] = field(default_factory=list)
    frames: int = 0
    frames_with_checksum: int = 0
    last: bool = False


class _Chunk:
    def __init__(self, tmp: Path, key: str) -> None:
        self.key, self.path = key, tmp / key.replace("/", "_")
        self._fh = self.path.open("wb")
        self._zw = zstandard.ZstdCompressor(level=ZSTD_LEVEL, threads=-1).stream_writer(
            self._fh, closefd=False
        )
        self.games = self.raw_bytes = 0

    def write(self, data: bytes) -> None:
        if not data:
            return
        if self.raw_bytes == 0 and not data.startswith(GAME_START):
            raise ValueError(f"{self.key} would not start at a game boundary")
        self._zw.write(data)
        self.games += count_game_starts(data, at_line_start=True)
        self.raw_bytes += len(data)

    def close(self) -> dict[str, Any]:
        self._zw.close()  # type: ignore[no-untyped-call]  # zstandard stub gap
        self._fh.close()
        return {
            "key": self.key,
            "games": self.games,
            "uncompressed_bytes": self.raw_bytes,
            "compressed_bytes": self.path.stat().st_size,
        }


def first_game_at_or_after(data: bytes, start: int) -> int:
    """Offset of the first game start in data at or after `start` (data begins a line)."""
    if start == 0 and data.startswith(GAME_START):
        return 0
    idx = data.find(NL_GAME_START, max(start - 1, 0))
    return idx + 1 if idx >= 0 else -1


class Slicer:
    def __init__(
        self,
        month: str,
        source: ByteSource,
        sink: SliceSink,
        tmp: Path,
        *,
        chunk_bytes: int = DEFAULT_CHUNK_BYTES,
        slice_chunks: int = DEFAULT_SLICE_CHUNKS,
        ahead: int = 1,
        poll_s: float = 10.0,
        max_restarts: int = DEFAULT_MAX_RESTARTS,
        max_outage_s: float = DEFAULT_MAX_OUTAGE_S,
        max_slices: int | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.month, self.source, self.sink, self.tmp = month, source, sink, tmp
        self.chunk_bytes, self.slice_chunks = chunk_bytes, slice_chunks
        self.ahead, self.poll_s, self.max_restarts, self.sleep = ahead, poll_s, max_restarts, sleep
        self.max_outage_s, self.clock = max_outage_s, clock
        # A sample (the demo): stop after max_slices slices; the month manifest says so.
        self.max_slices = max_slices
        self.last_byte_at = clock()  # when the network last delivered anything
        self.high_water = 0  # furthest file offset ever received
        self.sha = hashlib.sha256()
        self.hashed_from_start = True  # false once anything was skipped (resume)
        self.hashed_upto = 0

    def prefix(self, k: int) -> str:
        return f"raw/{self.month}/slice-{k:02d}/"

    # ---- state -----------------------------------------------------------------------------
    def completed(self) -> list[SliceInfo]:
        """Slices whose manifest exists, in order (stops at the first gap)."""
        done, k = [], 0
        while (m := self.sink.get_json(self.prefix(k) + "_manifest.json")) is not None:
            done.append(SliceInfo(**m))
            if done[-1].last:
                break
            k += 1
        return done

    def wait_for_room(self, k: int) -> None:
        """Backpressure: slice k may start once slice k - ahead is retired."""
        older = k - self.ahead
        waited = False
        while older >= 0 and not self.sink.exists(self.prefix(older) + "_done"):
            self.sleep(self.poll_s)
            waited = True
        if waited:  # waiting for the pipeline is not a network outage
            self.last_byte_at = self.clock()

    # ---- one slice -------------------------------------------------------------------------
    def _hash(self, offset: int, chunk: bytes) -> bytes:
        """Feed the whole-file hash while it is still contiguous from byte 0."""
        if self.hashed_from_start and offset == self.hashed_upto:
            self.sha.update(chunk)
            self.hashed_upto += len(chunk)
        elif self.hashed_from_start:
            self.hashed_from_start = False
        return chunk

    def _stream(self, offset: int) -> Iterator[bytes]:
        pos = offset
        for chunk in self.source.open(offset):
            pos += len(chunk)
            self.last_byte_at = self.clock()
            self.high_water = max(self.high_water, pos)
            yield self._hash(pos - len(chunk), chunk)

    def _frames_from(self, offset: int, skip: int) -> Iterator[tuple[Frame, int]]:
        """(frame, decompressed bytes to skip in it): only the first frame starts mid-frame."""
        for i, frame in enumerate(frames(self._stream(offset), offset)):
            yield frame, (skip if i == 0 else 0)

    def run_slice(
        self, info: SliceInfo, items: Iterator[tuple[Frame, int]]
    ) -> tuple[SliceInfo, tuple[Frame, int] | None]:
        """Write slice `info.slice` from `items`; return it and the frame the next one starts in."""
        self.sink.delete_prefix(self.prefix(info.slice))
        chunk_i, current = 0, None
        carry = b""
        for frame, frame_skip in items:
            info.frames += 1
            info.frames_with_checksum += frame.has_checksum
            raw = frame.raw[frame_skip:]
            in_frame_from = len(carry)  # where this frame's bytes begin inside `block`
            block = carry + raw
            cut = block.rfind(b"\n")
            carry, block = block[cut + 1 :], block[: cut + 1]
            pos = 0
            while pos < len(block):
                if current is None:
                    current = _Chunk(
                        self.tmp, f"{self.prefix(info.slice)}chunk-{chunk_i:05d}.pgn.zst"
                    )
                if current.raw_bytes < self.chunk_bytes:
                    current.write(block[pos:])
                    break
                nxt = first_game_at_or_after(block, pos)
                if nxt < 0:
                    current.write(block[pos:])
                    break
                slice_full = chunk_i + 1 >= self.slice_chunks
                if slice_full and nxt < in_frame_from:
                    nxt = first_game_at_or_after(block, in_frame_from)  # cut inside this frame
                    if nxt < 0:
                        current.write(block[pos:])
                        break
                current.write(block[pos:nxt])
                info.chunks.append(self._upload(current))
                current = None
                chunk_i += 1
                if slice_full:
                    info.next_frame_offset = frame.offset
                    info.next_skip_bytes = frame_skip + (nxt - in_frame_from)
                    if self.max_slices is not None and info.slice + 1 >= self.max_slices:
                        info.last = True  # a sample ends here; the rest is not read
                        return self._commit(info), None
                    return self._commit(info), (frame, info.next_skip_bytes)
                pos = nxt
        if carry:
            if current is None:
                current = _Chunk(self.tmp, f"{self.prefix(info.slice)}chunk-{chunk_i:05d}.pgn.zst")
            current.write(carry)
        if current is not None and current.raw_bytes:
            info.chunks.append(self._upload(current))
        info.last = True
        return self._commit(info), None

    def _upload(self, chunk: _Chunk) -> dict[str, Any]:
        meta = chunk.close()
        self.sink.upload_file(chunk.path, chunk.key)
        chunk.path.unlink()
        log.info("%s: %d games", chunk.key, meta["games"])
        return meta

    def _commit(self, info: SliceInfo) -> SliceInfo:
        info.games = sum(c["games"] for c in info.chunks)
        info.raw_bytes = sum(c["uncompressed_bytes"] for c in info.chunks)
        self.sink.put_json(self.prefix(info.slice) + "_manifest.json", asdict(info))
        return info

    # ---- the month -------------------------------------------------------------------------
    def run(self, expected_sha256: str | None = None) -> dict[str, Any]:
        started = time.monotonic()
        self.tmp.mkdir(parents=True, exist_ok=True)
        slices = self.completed()
        month_key = f"raw/{self.month}/_manifest.json"
        if slices and slices[-1].last:
            existing = self.sink.get_json(month_key)
            if existing is not None and existing.get("sample") and self.max_slices is None:
                raise ValueError(
                    f"{self.month} holds a sample of {existing['slices']} slice(s), not the "
                    "whole month: rerun with FRESH=1 to process it fully"
                )
            if existing is not None:
                # Already sliced (a rerun, e.g. the flow resuming): nothing to download, and
                # the existing manifest keeps the SHA-256 verified by the original run.
                log.info("%s: already sliced (%d slices); nothing to do", self.month, len(slices))
                return existing
        if slices:
            self.hashed_from_start = False  # resuming: earlier bytes are not re-read
        restarts = 0
        stalled = 0  # failures in a row that got no further into the file
        high_water_at_failure = -1
        items: Iterator[tuple[Frame, int]] | None = None
        while not slices or not slices[-1].last:
            k = len(slices)
            prev = slices[-1] if slices else None
            info = SliceInfo(
                slice=k,
                start_frame_offset=prev.next_frame_offset if prev else 0,
                start_skip_bytes=prev.next_skip_bytes if prev else 0,
            )
            self.wait_for_room(k)
            if items is None:  # first slice of this run, or after an interruption
                items = self._frames_from(info.start_frame_offset, info.start_skip_bytes)
            try:
                done, leftover = self.run_slice(info, items)
                slices.append(done)
                if leftover is not None:
                    items = itertools.chain([leftover], items)
            except RESTARTABLE as err:
                items = None
                restarts += 1
                stalled = stalled + 1 if self.high_water <= high_water_at_failure else 0
                high_water_at_failure = self.high_water
                outage = self.clock() - self.last_byte_at
                if stalled > self.max_restarts or outage > self.max_outage_s:
                    log.error(
                        "slice %d: giving up after %d failures in a row without progress, "
                        "%.0f s without data (%s)",
                        k,
                        stalled,
                        outage,
                        err,
                    )
                    raise
                wait = min(60.0, 2.0 ** (stalled + 1))
                log.warning(
                    "slice %d interrupted (%s); %.0f s without data, retrying in %.0f s",
                    k,
                    err,
                    outage,
                    wait,
                )
                self.hashed_from_start = False
                self.sleep(wait)
        # A sample reads only part of the file: its hash cannot match the published one.
        whole = self.hashed_from_start and self.max_slices is None
        sha = self.sha.hexdigest() if whole else None
        if sha and expected_sha256 and sha != expected_sha256:
            raise ValueError(f"{self.month}: SHA-256 {sha} != published {expected_sha256}")
        manifest = {
            "month": self.month,
            "sliced": True,
            "slices": len(slices),
            "games_total": sum(s.games for s in slices),
            "uncompressed_bytes_total": sum(s.raw_bytes for s in slices),
            "chunks": [c for s in slices for c in s.chunks],
            "frames": sum(s.frames for s in slices),
            "frames_with_checksum": sum(s.frames_with_checksum for s in slices),
            "source_sha256": sha,
            "sha256_verified": bool(sha and expected_sha256),
            "restarts": restarts,
            "sample": self.max_slices is not None,
            "duration_s": round(time.monotonic() - started, 1),
            "created_at": datetime.now(UTC).isoformat(timespec="seconds"),
        }
        self.sink.put_json(f"raw/{self.month}/_manifest.json", manifest)
        return manifest


DEFAULT_CONNECTIONS = 1  # parallel mode unproven against Lichess (ADR-017)
DEFAULT_BLOCK_BYTES = 32 << 20


class HttpSource:
    """The month's file over HTTPS, from any offset.

    ``connections=1`` (default) is one plain stream. With more, the file is fetched as
    consecutive byte ranges by that many connections at once and yielded in order; about
    ``connections + 1`` blocks are in memory (5 x 32 MiB). Lichess's speed per connection
    varies (0.8 MiB/s on 2026-12-03, 12 MB/s on 2026-12-07); the parallel mode helps when it
    is slow, but against Lichess it delivered no first range in 2 minutes on 2026-12-07
    (cause not found), so it is opt-in: ``--connections 4``.
    """

    def __init__(
        self,
        url: str,
        connections: int = DEFAULT_CONNECTIONS,
        block_bytes: int = DEFAULT_BLOCK_BYTES,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        from ingest.download import USER_AGENT

        self.url, self.connections, self.block_bytes = url, connections, block_bytes
        self.client = httpx.Client(
            headers={"User-Agent": USER_AGENT},
            timeout=httpx.Timeout(60.0, read=120.0),
            follow_redirects=True,
            transport=transport,
            limits=httpx.Limits(max_connections=max(1, connections)),
        )
        self._size: int | None = None

    def size(self) -> int:
        if self._size is None:
            resp = self.client.head(self.url)
            resp.raise_for_status()
            self._size = int(resp.headers["content-length"])
        return self._size

    def open(self, offset: int) -> Iterator[bytes]:
        if self.connections <= 1:
            yield from self._stream(offset)
        else:
            yield from self._blocks(offset)

    def _stream(self, offset: int) -> Iterator[bytes]:
        headers = {"Range": f"bytes={offset}-"} if offset else {}
        with self.client.stream("GET", self.url, headers=headers) as resp:
            if offset and resp.status_code != 206:
                raise RuntimeError(f"range request at {offset} answered {resp.status_code}")
            resp.raise_for_status()
            yield from resp.iter_bytes(1 << 20)

    def _fetch(self, start: int, end: int) -> bytes:
        resp = self.client.get(self.url, headers={"Range": f"bytes={start}-{end}"})
        if resp.status_code != 206:
            raise RuntimeError(f"range request at {start} answered {resp.status_code}")
        if len(resp.content) != end - start + 1:
            raise httpx.RemoteProtocolError(
                f"range {start}-{end}: received {len(resp.content)} bytes"
            )
        return resp.content

    def _blocks(self, offset: int) -> Iterator[bytes]:
        from collections import deque
        from concurrent.futures import Future, ThreadPoolExecutor

        size = self.size()
        starts = iter(range(offset, size, self.block_bytes))
        pool = ThreadPoolExecutor(self.connections, thread_name_prefix="range")
        pending: deque[Future[bytes]] = deque()
        try:
            for start in itertools.islice(starts, self.connections):
                pending.append(pool.submit(self._fetch, start, self._end(start, size)))
            while pending:
                block = pending.popleft().result()  # in order; a failed range raises here
                nxt = next(starts, None)
                if nxt is not None:
                    pending.append(pool.submit(self._fetch, nxt, self._end(nxt, size)))
                yield block
        finally:
            pool.shutdown(wait=False, cancel_futures=True)

    def _end(self, start: int, size: int) -> int:
        return min(start + self.block_bytes, size) - 1


def s3_slice_sink(bucket: str) -> "SliceSink":
    from botocore.exceptions import ClientError

    from ingest.chunk import S3ChunkSink

    class S3SliceSink(S3ChunkSink):
        def get_json(self, key: str) -> dict[str, Any] | None:
            try:
                body = self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
            except ClientError as err:
                if err.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
                    return None
                raise
            return dict(json.loads(body))

        def exists(self, key: str) -> bool:
            try:
                self.s3.head_object(Bucket=self.bucket, Key=key)
            except ClientError as err:
                if err.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                    return False
                raise
            return True

    return S3SliceSink(bucket)


def main() -> None:
    import argparse
    import os

    from ingest.download import BASE_URL, fetch_expected_sha256, file_name
    from ops.months import validate_month
    from ops.runs import RunRecorder, default_sink

    parser = argparse.ArgumentParser(description="Stream a month into the lake slice by slice.")
    parser.add_argument("--month", required=True)
    parser.add_argument("--slice-chunks", type=int, default=DEFAULT_SLICE_CHUNKS)
    parser.add_argument("--ahead", type=int, default=1)
    parser.add_argument("--chunk-mb", type=int, default=DEFAULT_CHUNK_BYTES >> 20)
    parser.add_argument("--max-slices", type=int, help="stop after N slices: a sample (demo)")
    parser.add_argument("--no-wait", action="store_true", help="no backpressure (standalone test)")
    parser.add_argument(
        "--connections",
        type=int,
        default=DEFAULT_CONNECTIONS,
        help="parallel range requests (opt-in, unproven against Lichess; ADR-017)",
    )
    parser.add_argument(
        "--max-outage-min",
        type=float,
        default=DEFAULT_MAX_OUTAGE_S / 60,
        help="give up after this many minutes without receiving any data",
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    month = validate_month(args.month)

    with httpx.Client(follow_redirects=True, timeout=60) as c:
        expected = fetch_expected_sha256(c, month)
    data_dir = Path(os.environ.get("DATA_DIR", "data"))
    slicer = Slicer(
        month,
        HttpSource(f"{BASE_URL}/{file_name(month)}", connections=args.connections),
        s3_slice_sink(os.environ["LAKE_BUCKET"]),
        data_dir / "tmp" / f"slices-{month}",
        chunk_bytes=args.chunk_mb << 20,
        max_slices=args.max_slices,
        slice_chunks=args.slice_chunks,
        ahead=10**6 if args.no_wait else args.ahead,
        max_outage_s=args.max_outage_min * 60,
    )
    with RunRecorder("slice", month, default_sink()) as rec:
        m = slicer.run(expected)
        rec.set(
            rows_out=m["games_total"], bytes_out=sum(c["compressed_bytes"] for c in m["chunks"])
        )
        rec.details.update({k: v for k, v in m.items() if k != "chunks"})
        # FR-DL3: the slicer's count is the source of truth for every later stage.
        rec.reconcile("source", expected=m["games_total"], actual=m["games_total"])
    print(
        f"SLICE month={month} games={m['games_total']} slices={m['slices']} "
        f"chunks={len(m['chunks'])} raw_mib={m['uncompressed_bytes_total'] / 2**20:.0f} "
        f"frames={m['frames']} with_checksum={m['frames_with_checksum']} "
        f"sha256_verified={m['sha256_verified']} restarts={m['restarts']} seconds={m['duration_s']}"
    )


if __name__ == "__main__":
    main()
