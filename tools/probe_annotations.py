"""PRD Q3: in which months do `%clk` and `%eval` annotations appear?

Reads only the first bytes of each month's .pgn.zst (zstd decompresses from the start),
counts games with clock / eval comments and prints one sample of each. Fair use: one
request at a time with a pause in between.

    uv run python -m tools.probe_annotations 2016-06 2018-06
"""

import argparse
import io
import re
import time

import httpx
import zstandard

from ingest.download import BASE_URL, USER_AGENT, file_name, validate_month

PROBE_BYTES = 2 << 20
CLK = re.compile(r"\[%clk [^\]]+\]")
EVAL = re.compile(r"\[%eval [^\]]+\]")


def months_between(start: str, end: str) -> list[str]:
    y, m = map(int, validate_month(start).split("-"))
    out = []
    while f"{y:04d}-{m:02d}" <= validate_month(end):
        out.append(f"{y:04d}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def probe(client: httpx.Client, month: str) -> dict[str, object]:
    resp = client.get(
        f"{BASE_URL}/{file_name(month)}", headers={"Range": f"bytes=0-{PROBE_BYTES - 1}"}
    )
    resp.raise_for_status()
    # Files are pzstd-style: skippable frame + data frame, repeated. decompressobj() would
    # stop after the first (skippable) frame, so read across frames until the cut.
    reader = zstandard.ZstdDecompressor().stream_reader(
        io.BytesIO(resp.content), read_across_frames=True
    )
    out = bytearray()
    try:
        while chunk := reader.read(1 << 16):
            out += chunk
    except zstandard.ZstdError:
        pass  # the partial download ends mid-frame
    text = bytes(out)
    games = text.decode("utf-8", errors="replace").split("\n[Event ")[:-1]  # last may be cut
    clk = [g for g in games if "[%clk" in g]
    ev = [g for g in games if "[%eval" in g]
    return {
        "month": month,
        "games": len(games),
        "with_clk": len(clk),
        "with_eval": len(ev),
        "clk_sample": (CLK.findall(clk[0])[:2] if clk else []),
        "eval_sample": (EVAL.findall(ev[0])[:3] if ev else []),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("start")
    parser.add_argument("end")
    args = parser.parse_args()
    with httpx.Client(headers={"User-Agent": USER_AGENT}, timeout=60) as client:
        for month in months_between(args.start, args.end):
            r = probe(client, month)
            print(
                f"{r['month']}  games={r['games']:>5}  clk={r['with_clk']:>5}  "
                f"eval={r['with_eval']:>4}  {r['clk_sample']} {r['eval_sample']}"
            )
            time.sleep(1.0)


if __name__ == "__main__":
    main()
