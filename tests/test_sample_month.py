import struct

import zstandard as zstd

from tools.sample_month import SKIPPABLE_MAGIC, GameCounter, measure, pzstd_frames

GAME = b'[Event "Rated Blitz game"]\n[Site "x"]\n\n1. e4 { [%clk 0:03:00] } e5 1-0\n\n'
PLAIN = b'[Event "Rated Bullet game"]\n[Site "y"]\n\n1. d4 d5 0-1\n\n'


def pzstd(pieces: list[bytes]) -> bytes:
    """Build a pzstd-style stream: a 4-byte skippable frame announcing each data frame's size."""
    out = b""
    for piece in pieces:
        frame = zstd.ZstdCompressor(level=3).compress(piece)
        out += struct.pack("<III", SKIPPABLE_MAGIC, 4, len(frame)) + frame
    return out


def test_frames_found_and_a_truncated_last_frame_ignored() -> None:
    buf = pzstd([GAME * 3, PLAIN * 2, GAME])
    frames = pzstd_frames(buf)
    assert len(frames) == 3
    assert len(pzstd_frames(buf[:-5])) == 2  # cut inside the last frame


def test_game_counter_handles_games_split_across_pieces() -> None:
    text = GAME + PLAIN + GAME
    counter = GameCounter()
    for i in range(0, len(text), 7):  # arbitrary cut points, even inside "\n[Event "
        counter.feed(text[i : i + 7])
    counter.finish()
    assert (counter.games, counter.with_clock, counter.with_eval) == (3, 2, 0)


def test_measure_counts_games_and_ratios() -> None:
    result = measure(pzstd([GAME * 50, PLAIN * 50]), recompress_mib=1)
    assert result["frames"] == 2
    assert result["games"] == 100
    assert result["share_with_clock"] == 0.5
    assert result["raw_over_compressed"] > 1
