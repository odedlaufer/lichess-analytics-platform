"""Prefect flow for a large month, slice by slice (Phase 5, ADR-017).

    make month-sliced M=2026-10 [SLICE_CHUNKS=100]

The slicer streams the month from Lichess into raw/{month}/slice-{k}/ in the background and
waits (backpressure, `ahead`) until slice k + 1 - ahead is done before writing slice k + 1.
With the default ahead=2 the next slice downloads while this one is processed. Meanwhile this
flow processes each slice as soon as its manifest appears (`make slice-process`: bronze ->
raw cleanup -> silver -> annotations -> done -> bronze retired). After the last slice:
finalize (month-level reconciliation, duplicates across slices) -> maintenance -> ch-load.

Rerunning resumes: the slicer skips finished slices, slices with a _done marker are skipped
here, and every stage is idempotent. If anything fails the slicer is stopped.

    make smoke [M=2013-01]

The same flow on a small month, one chunk per slice (2013-01: 3 slices, ~3 minutes; a chunk
is never smaller than one ~32 MiB zstd frame of the source file), from scratch
(`fresh` deletes the month's raw/ slices and markers first) and with a forced ClickHouse load:
a quick end-to-end check of every stage before a long run on a large month.
"""

import argparse
import os
import subprocess
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, Protocol

from prefect import flow, get_run_logger

from flows.pipeline import ALERTS, run_stage
from ingest.slicer import DEFAULT_CHUNK_BYTES, DEFAULT_SLICE_CHUNKS
from ops.months import validate_month

POLL_S = 10.0
DEFAULT_AHEAD = 2  # slice k + 1 downloads while slice k is processed (ahead=1: no overlap)
SLICE_WAIT_S = 3 * 3600  # one slice is ~4 GiB compressed: ~11 min at 6 MiB/s; generous
AFTER_SLICES = ("slice-finalize", "maintenance", "ch-load")


class Store(Protocol):
    def get_json(self, key: str) -> dict[str, Any] | None: ...
    def exists(self, key: str) -> bool: ...


class Deleter(Protocol):
    def delete_prefix(self, prefix: str) -> int: ...


def slice_key(month: str, k: int, name: str) -> str:
    return f"raw/{month}/slice-{k:02d}/{name}"


def wait_for_slice(
    store: Store,
    month: str,
    k: int,
    slicer_exit: Callable[[], int | None],
    *,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    poll_s: float = POLL_S,
    timeout_s: float = SLICE_WAIT_S,
) -> dict[str, Any]:
    """Slice k's manifest once the slicer has written it.

    Fails fast if the slicer exits without writing it (crash, or the month has fewer slices
    than expected), and after `timeout_s` without progress.
    """
    deadline = clock() + timeout_s
    while True:
        manifest = store.get_json(slice_key(month, k, "_manifest.json"))
        if manifest is not None:
            return manifest
        code = slicer_exit()
        if code is not None:
            # The manifest may have landed between the read and the exit check.
            manifest = store.get_json(slice_key(month, k, "_manifest.json"))
            if manifest is not None:
                return manifest
            raise RuntimeError(f"slicer exited ({code}) before slice {k} of {month} was written")
        if clock() > deadline:
            raise TimeoutError(f"slice {k} of {month} not written after {timeout_s:.0f} s")
        sleep(poll_s)


def process_slices(
    store: Store,
    month: str,
    slicer_exit: Callable[[], int | None],
    process: Callable[[int], None],
    log: Callable[[str], None] = print,
    **wait_kwargs: Any,
) -> int:
    """Process every slice in order; returns how many slices the month has."""
    k = 0
    while True:
        manifest = wait_for_slice(store, month, k, slicer_exit, **wait_kwargs)
        if store.exists(slice_key(month, k, "_done")):
            log(f"SLICE {month}/s{k:02d} already done: skipped")
        else:
            process(k)
        if manifest.get("last"):
            return k + 1
        k += 1


def slicer_cmd(
    month: str, slice_chunks: int, ahead: int, chunk_mb: int, max_slices: int | None = None
) -> list[str]:
    cmd = [
        "make",
        "slice",
        f"M={month}",
        f"SLICE_CHUNKS={slice_chunks}",
        f"AHEAD={ahead}",
        f"CHUNK_MB={chunk_mb}",
    ]
    return cmd + ([f"MAX_SLICES={max_slices}"] if max_slices else [])


def compact(month: str, log: Callable[[str], None]) -> None:
    """Reclaim the space of deleted chunks and bronze after each slice (ADR-018).

    Without it a 95M-game month filled the laptop's disk; with SeaweedFS's own schedule the
    space came back too late. A failed compaction is logged, not fatal: the next one retries.
    """
    try:
        run_stage.with_options(name="lake-compact", task_run_name=f"lake-compact-{month}")(
            "lake-compact", month
        )
    except Exception as err:
        log(f"SLICE {month}: lake compaction failed ({str(err).splitlines()[0]}); continuing")


def start_fresh(store: Deleter, month: str) -> int:
    """Delete the month's raw/ objects (slices, markers, manifests): the next run starts over."""
    return store.delete_prefix(f"raw/{validate_month(month)}/")


def start_slicer(cmd: list[str], log_path: Path) -> subprocess.Popen[bytes]:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("ab") as out:
        return subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT)


@flow(name="process-month-sliced", **ALERTS)
def process_month_sliced(
    month: str,
    slice_chunks: int = DEFAULT_SLICE_CHUNKS,
    ahead: int = DEFAULT_AHEAD,
    chunk_mb: int = DEFAULT_CHUNK_BYTES >> 20,
    fresh: bool = False,
    force_load: bool = False,
    max_slices: int | None = None,
) -> int:
    from ingest.slicer import s3_slice_sink

    logger = get_run_logger()
    validate_month(month)
    store = s3_slice_sink(os.environ["LAKE_BUCKET"])
    log_path = Path(os.environ.get("DATA_DIR", "data")) / "logs" / f"slice-{month}.log"
    if fresh:
        logger.info(f"SLICE {month}: fresh start, removed {start_fresh(store, month)} raw objects")
    slicer = start_slicer(slicer_cmd(month, slice_chunks, ahead, chunk_mb, max_slices), log_path)

    def process_one(k: int) -> None:
        run_stage.with_options(
            name="slice-process", task_run_name=f"slice-process-{month}-s{k:02d}"
        )("slice-process", month, {"K": str(k)})
        compact(month, logger.info)

    logger.info(f"SLICE {month}: slicer started (pid {slicer.pid}, log {log_path})")
    try:
        n = process_slices(
            store,
            month,
            slicer.poll,
            process_one,
            logger.info,
        )
        code = slicer.wait()
        if code != 0:
            raise RuntimeError(f"slicer exited {code}; see {log_path}")
    finally:
        if slicer.poll() is None:
            slicer.terminate()
            slicer.wait(timeout=60)
    logger.info(f"SLICE {month}: {n} slices done")
    for target in AFTER_SLICES:
        extra = {"FORCE": "1"} if force_load and target == "ch-load" else None
        run_stage.with_options(name=target, task_run_name=f"{target}-{month}")(target, month, extra)
    return n


def main() -> None:
    parser = argparse.ArgumentParser(description="Process a large month slice by slice.")
    parser.add_argument("--month", required=True)
    parser.add_argument("--slice-chunks", type=int, default=DEFAULT_SLICE_CHUNKS)
    parser.add_argument("--ahead", type=int, default=DEFAULT_AHEAD)
    parser.add_argument("--chunk-mb", type=int, default=DEFAULT_CHUNK_BYTES >> 20)
    parser.add_argument("--fresh", action="store_true", help="delete the month's raw/ first")
    parser.add_argument("--force-load", action="store_true", help="reload ClickHouse")
    parser.add_argument("--max-slices", type=int, help="a sample: stop after N slices (demo)")
    args = parser.parse_args()
    process_month_sliced(
        args.month,
        args.slice_chunks,
        args.ahead,
        args.chunk_mb,
        args.fresh,
        args.force_load,
        args.max_slices,
    )


if __name__ == "__main__":
    main()
