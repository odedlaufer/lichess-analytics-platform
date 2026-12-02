import hashlib
import random
import struct
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest
import zstandard as zstd

from ingest.slicer import SKIPPABLE_MAGIC, Slicer, TruncatedStreamError

MONTH = "2026-10"


def make_month(n_games: int = 400, seed: int = 7) -> bytes:
    rng = random.Random(seed)
    games = []
    for i in range(n_games):
        moves = " ".join(
            f"{m}. e4 {{ [%clk 0:0{rng.randint(1, 9)}:00] }} e5" for m in range(rng.randint(1, 60))
        )
        games.append(
            f'[Event "Rated Blitz game"]\n[Site "https://lichess.org/g{i:07d}"]\n\n{moves} 1-0\n\n'
        )
    return "".join(games).encode()


def pzstd(raw: bytes, frame_raw: int = 2_000, checksum: bool = True) -> bytes:
    """Lichess-style file: independent frames cut at arbitrary bytes, each behind a size frame."""
    out = b""
    for i in range(0, len(raw), frame_raw):
        frame = zstd.ZstdCompressor(level=3, write_checksum=checksum).compress(
            raw[i : i + frame_raw]
        )
        out += struct.pack("<III", SKIPPABLE_MAGIC, 4, len(frame)) + frame
    return out


class Source:
    """The file from an offset in odd-sized pieces; can fail once or end early."""

    def __init__(
        self,
        data: bytes,
        fail_at: int | None = None,
        truncate_at: int | None = None,
        fail_times: int = 1,
    ) -> None:
        self.data, self.fail_at, self.truncate_at, self.fail_times = (
            data,
            fail_at,
            truncate_at,
            fail_times,
        )
        self.opens: list[int] = []

    def open(self, offset: int) -> Iterator[bytes]:
        self.opens.append(offset)
        end = len(self.data)
        failing = self.fail_times > 0
        if failing and self.truncate_at is not None:
            end = min(end, self.truncate_at)
        pos = offset
        while pos < end:
            if failing and self.fail_at is not None and pos >= self.fail_at:
                self.fail_times -= 1
                raise httpx.ReadError("connection reset")
            piece = self.data[pos : min(pos + 777, end)]
            pos += len(piece)
            yield piece
        if failing and self.truncate_at is not None:
            self.fail_times -= 1


class Sink:
    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}
        self.json: dict[str, dict[str, Any]] = {}
        self.uploads: list[str] = []

    def delete_prefix(self, prefix: str) -> int:
        keys = [k for k in [*self.files, *self.json] if k.startswith(prefix)]
        for k in keys:
            self.files.pop(k, None)
            self.json.pop(k, None)
        return len(keys)

    def upload_file(self, local: Path, key: str) -> None:
        self.files[key] = local.read_bytes()
        self.uploads.append(key)

    def put_json(self, key: str, obj: dict[str, object]) -> None:
        self.json[key] = dict(obj)

    def get_json(self, key: str) -> dict[str, Any] | None:
        return self.json.get(key)

    def exists(self, key: str) -> bool:
        return key in self.json or key in self.files

    def reassemble(self) -> bytes:
        manifest = self.json[f"raw/{MONTH}/_manifest.json"]
        dctx = zstd.ZstdDecompressor()
        out = b""
        for chunk in manifest["chunks"]:
            with dctx.stream_reader(self.files[chunk["key"]]) as reader:
                out += reader.read()
        return out


def slicer(src: Source, sink: Sink, tmp: Path, **kw: Any) -> Slicer:
    kw.setdefault("ahead", 100)  # no backpressure unless a test asks for it
    return Slicer(
        MONTH, src, sink, tmp, chunk_bytes=1_500, slice_chunks=3, sleep=lambda s: None, **kw
    )


def test_every_byte_survives_in_game_aligned_chunks_across_slices(tmp_path: Path) -> None:
    raw = make_month()
    data = pzstd(raw)
    sink, src = Sink(), Source(data)
    manifest = slicer(src, sink, tmp_path).run(hashlib.sha256(data).hexdigest())
    assert sink.reassemble() == raw
    assert manifest["games_total"] == 400
    assert manifest["slices"] > 2
    dctx = zstd.ZstdDecompressor()
    for chunk in manifest["chunks"]:
        assert dctx.stream_reader(sink.files[chunk["key"]]).read(7) == b"[Event "
    assert src.opens == [0]  # one stream for all slices: no byte downloaded twice
    assert manifest["sha256_verified"] is True
    assert manifest["frames_with_checksum"] == manifest["frames"]


def test_wrong_published_checksum_is_rejected(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="SHA-256"):
        slicer(Source(pzstd(make_month())), Sink(), tmp_path).run("0" * 64)


def test_resume_after_a_crash_between_slices_keeps_finished_slices(tmp_path: Path) -> None:
    raw = make_month()
    data = pzstd(raw)
    sink = Sink()
    crash = Source(data, fail_at=len(data) // 2, fail_times=99)
    with pytest.raises(httpx.ReadError):
        slicer(crash, sink, tmp_path, max_restarts=0).run()
    finished = [k.removesuffix("_manifest.json") for k in sink.json if k.endswith("_manifest.json")]
    assert finished  # some slices completed before the crash
    uploads_before = len(sink.uploads)
    resumed = Source(data)
    manifest = slicer(resumed, sink, tmp_path).run()
    assert sink.reassemble() == raw
    assert resumed.opens[0] > 0  # resumed with a Range request, not from byte 0
    new_uploads = sink.uploads[uploads_before:]
    assert not [k for k in new_uploads if k.startswith(tuple(finished))]  # finished slices kept
    assert manifest["source_sha256"] is None  # skipped bytes cannot be hashed


def test_dropped_connection_restarts_only_the_current_slice(tmp_path: Path) -> None:
    raw = make_month()
    data = pzstd(raw)
    sink = Sink()
    manifest = slicer(Source(data, fail_at=len(data) // 3), sink, tmp_path).run()
    assert sink.reassemble() == raw
    assert manifest["restarts"] == 1


def test_stream_ending_inside_a_frame_is_restarted_then_fails_if_persistent(tmp_path: Path) -> None:
    raw = make_month()
    data = pzstd(raw)
    sink = Sink()
    manifest = slicer(Source(data, truncate_at=len(data) // 2 + 3), sink, tmp_path).run()
    assert sink.reassemble() == raw
    assert manifest["restarts"] == 1
    with pytest.raises(TruncatedStreamError):
        slicer(
            Source(data, truncate_at=len(data) // 2 + 3, fail_times=99),
            Sink(),
            tmp_path,
            max_restarts=2,
        ).run()


def test_backpressure_waits_for_the_previous_slice_to_be_done(tmp_path: Path) -> None:
    data = pzstd(make_month())
    sink = Sink()
    waits: list[int] = []

    def pipeline(_: float) -> None:  # stands in for bronze..retire finishing a slice
        done = [
            k
            for k in sink.json
            if k.endswith("_manifest.json")
            and k.replace("_manifest.json", "_done") not in sink.json
        ]
        waits.append(len(done))
        for k in done:
            sink.json[k.replace("_manifest.json", "_done")] = {}

    s = Slicer(
        MONTH,
        Source(data),
        sink,
        tmp_path,
        chunk_bytes=1_500,
        slice_chunks=3,
        ahead=1,
        sleep=pipeline,
    )
    manifest = s.run()
    assert manifest["slices"] > 2
    assert waits  # it had to wait for the pipeline at least once
    assert all(n == 1 for n in waits)  # never more than one undone slice ahead


class Clock:
    """Fake time: sleeping advances it; the network can be down until a given time."""

    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, s: float) -> None:
        self.sleeps.append(s)
        self.now += s


class DownUntil(Source):
    """DNS / Wi-Fi down: every open fails until `until` on the clock, after a first drop."""

    def __init__(self, data: bytes, clock: Clock, drop_at: int, until: float) -> None:
        super().__init__(data)
        self.clock, self.drop_at, self.until, self.dropped = clock, drop_at, until, False

    def open(self, offset: int) -> Iterator[bytes]:
        self.opens.append(offset)
        if self.dropped and self.clock() < self.until:
            raise httpx.ConnectError("[Errno 8] nodename nor servname provided, or not known")
        pos = offset
        while pos < len(self.data):
            if not self.dropped and pos >= self.drop_at:
                self.dropped = True
                raise httpx.ReadTimeout("The read operation timed out")
            piece = self.data[pos : pos + 777]
            pos += len(piece)
            yield piece


def outage_slicer(src: Source, sink: Sink, tmp: Path, clock: Clock, **kw: Any) -> Slicer:
    return Slicer(
        MONTH,
        src,
        sink,
        tmp,
        chunk_bytes=1_500,
        slice_chunks=3,
        ahead=100,
        sleep=clock.sleep,
        clock=clock,
        **kw,
    )


def test_ten_minute_outage_is_waited_out(tmp_path: Path) -> None:
    raw = make_month()
    data = pzstd(raw)
    clock, sink = Clock(), Sink()
    src = DownUntil(data, clock, drop_at=len(data) // 2, until=600)
    manifest = outage_slicer(src, sink, tmp_path, clock).run()
    assert sink.reassemble() == raw
    assert manifest["restarts"] > 5  # the old limit of 5 retries would have failed here
    assert max(clock.sleeps) == 60  # backoff capped at a minute
    assert clock.sleeps[:3] == [2, 4, 8]


def test_outage_longer_than_the_budget_gives_up(tmp_path: Path) -> None:
    data = pzstd(make_month())
    clock = Clock()
    src = DownUntil(data, clock, drop_at=len(data) // 2, until=10**9)
    with pytest.raises(httpx.ConnectError):
        outage_slicer(src, Sink(), tmp_path, clock, max_outage_s=20 * 60).run()
    assert 20 * 60 < clock.now < 20 * 60 + 61  # gave up right after the budget, not before


def test_a_failure_after_progress_is_not_a_stall(tmp_path: Path) -> None:
    raw = make_month()
    data = pzstd(raw)
    sink = Sink()
    # One drop after data flowed: retried even with max_restarts=0 (the old rule gave up).
    src = Source(data, fail_at=len(data) // 4, fail_times=1)
    manifest = slicer(src, sink, tmp_path, max_restarts=0).run()
    assert sink.reassemble() == raw
    assert manifest["restarts"] == 1


def test_waiting_for_the_pipeline_resets_the_outage_clock(tmp_path: Path) -> None:
    clock, sink = Clock(), Sink()

    def pipeline_wait(s: float) -> None:  # the pipeline takes 3 hours to finish slice 0
        clock.now += 3 * 3600
        sink.json[f"raw/{MONTH}/slice-00/_done"] = {}

    s = Slicer(MONTH, Source(b""), sink, tmp_path, ahead=1, sleep=pipeline_wait, clock=clock)
    s.wait_for_room(1)
    assert clock.now == 3 * 3600
    assert s.last_byte_at == clock.now  # an outage right after this starts counting from now


def test_rerun_of_a_finished_month_downloads_nothing_and_keeps_its_manifest(tmp_path: Path) -> None:
    data = pzstd(make_month())
    sha = hashlib.sha256(data).hexdigest()
    sink = Sink()
    first = slicer(Source(data), sink, tmp_path).run(sha)
    rerun_src = Source(data)
    again = slicer(rerun_src, sink, tmp_path).run(sha)  # used to fail: SHA-256 of nothing
    assert rerun_src.opens == []  # not a byte downloaded
    assert again == first
    assert again["sha256_verified"] is True


def test_month_manifest_missing_after_the_last_slice_is_rebuilt_unverified(tmp_path: Path) -> None:
    raw = make_month()
    data = pzstd(raw)
    sink = Sink()
    slicer(Source(data), sink, tmp_path).run(hashlib.sha256(data).hexdigest())
    del sink.json[f"raw/{MONTH}/_manifest.json"]  # crash between last slice and month manifest
    src = Source(data)
    m = slicer(src, sink, tmp_path).run(hashlib.sha256(data).hexdigest())
    assert src.opens == []
    assert sink.reassemble() == raw
    assert m["games_total"] == 400
    assert m["sha256_verified"] is False  # nothing re-read, so nothing to verify


def test_sample_stops_after_max_slices_and_says_so(tmp_path: Path) -> None:
    data = pzstd(make_month())
    sink = Sink()
    m = slicer(Source(data), sink, tmp_path, max_slices=1).run(hashlib.sha256(data).hexdigest())
    assert m["slices"] == 1
    assert m["sample"] is True
    assert 0 < m["games_total"] < 400  # part of the month only
    assert m["sha256_verified"] is False  # a part cannot match the published hash
    first = sink.json[f"raw/{MONTH}/slice-00/_manifest.json"]
    assert first["last"] is True  # the flow stops after it
    with pytest.raises(ValueError, match="FRESH=1"):  # a full run must not take it as whole
        slicer(Source(data), sink, tmp_path).run()


def test_a_full_month_is_not_a_sample(tmp_path: Path) -> None:
    data = pzstd(make_month())
    m = slicer(Source(data), Sink(), tmp_path).run(hashlib.sha256(data).hexdigest())
    assert m["sample"] is False
    assert m["sha256_verified"] is True
