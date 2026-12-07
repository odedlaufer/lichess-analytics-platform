"""Prefect flows: process-month (FR-PF1, so far) and backfill (FR-PF2).

process-month runs the month's stages in order, each as a Prefect task wrapping its `make`
target (preflight, heartbeat and watchdog included). backfill runs process-month one month
at a time (concurrency 1: disk), skips months the ops tables show complete, and stops at the
first failure unless --continue-on-error. Rerunning resumes where it stopped.

Network stages retry with exponential backoff and jitter (FR-PF4); a flow that still fails
posts one Slack alert (ops/alerts.py).

    make backfill FROM=2013-01 TO=2016-12
"""

import argparse
import re
import subprocess
from collections import deque
from typing import Any

from prefect import flow, get_run_logger, task
from prefect.tasks import exponential_backoff

from ops.alerts import flow_failed
from ops.clickhouse import ClickHouseHTTP
from ops.months import months_between, validate_month

STAGES = (
    "download",
    "chunk",
    "bronze",
    "raw-cleanup",
    "silver",
    "annotations",
    "bronze-retire",
    "maintenance",
    "ch-load",
)
NETWORK_STAGES = {"download"}
RETRIES = 3
RETRY_DELAYS = exponential_backoff(backoff_factor=30)(RETRIES)  # 30, 60, 120 s
RETRY_JITTER = 0.5  # each delay up to 50% longer, so reruns do not hit Lichess in step
ALERTS: dict[str, Any] = {"on_failure": [flow_failed], "on_crashed": [flow_failed]}
COMPLETE_JOBS = ("bronze", "silver", "annotations", "maintenance")
PROFILES = "lake spark olap"
TIMEOUT_MIN = 90
KEY_LINE = re.compile(
    r"^(DOWNLOAD|CHUNK|BRONZE|RAW_CLEANUP|SILVER|ANNOTATIONS|MAINTENANCE|RETIRE|CH_LOAD|"
    r"SLICE|FINALIZE|"
    r"PREFLIGHT|  - |"
    r"PROGRESS|WATCHDOG)|SystemExit|Error:|Exception:"
)


def key_lines(chunk: str) -> list[str]:
    """Lines worth forwarding (Spark progress bars use \\r, so split on both)."""
    return [line for line in chunk.replace("\r", "\n").splitlines() if KEY_LINE.search(line)]


def is_complete(latest_status: dict[str, str], silver_reconciled: bool) -> bool:
    return silver_reconciled and all(latest_status.get(j) == "success" for j in COMPLETE_JOBS)


def month_complete(ch: ClickHouseHTTP, month: str) -> bool:
    m = validate_month(month)
    rows = ch.query(
        "SELECT job, argMax(status, started_at) FROM ops.pipeline_runs "
        f"WHERE month = '{m}' GROUP BY job FORMAT TSV"
    )
    latest = dict(line.split("\t", 1) for line in rows.splitlines() if line)
    rec = ch.query(
        "SELECT countIf(reconciled) FROM ops.reconciliation FINAL "
        f"WHERE month = '{m}' AND stage = 'silver' FORMAT TSV"
    ).strip()
    return is_complete(latest, rec not in ("", "0"))


@task
def run_stage(target: str, month: str, extra: dict[str, str] | None = None) -> None:
    logger = get_run_logger()
    cmd = ["make", target, f"M={month}", f"PROFILES={PROFILES}", f"TIMEOUT_MIN={TIMEOUT_MIN}"]
    cmd += [f"{k}={v}" for k, v in (extra or {}).items()]
    tail: deque[str] = deque(maxlen=40)
    with subprocess.Popen(
        cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1
    ) as proc:
        assert proc.stdout is not None
        for chunk in proc.stdout:
            tail.extend(chunk.replace("\r", "\n").splitlines())
            for line in key_lines(chunk):
                logger.info(line[:600])
        code = proc.wait()
    if code != 0:
        raise RuntimeError(
            f"make {target} M={month} exited {code}; last lines:\n" + "\n".join(tail)
        )


def retry_options(target: str) -> dict[str, Any]:
    """Retries with backoff for network stages; none for the rest (they fail for a reason)."""
    if target not in NETWORK_STAGES:
        return {"retries": 0}
    return {
        "retries": RETRIES,
        "retry_delay_seconds": RETRY_DELAYS,
        "retry_jitter_factor": RETRY_JITTER,
    }


@flow(name="process-month", **ALERTS)
def process_month(month: str) -> None:
    validate_month(month)
    for target in STAGES:
        run_stage.with_options(
            name=target, task_run_name=f"{target}-{month}", **retry_options(target)
        )(target, month)


@flow(name="backfill", **ALERTS)
def backfill(start: str, end: str, force: bool = False, continue_on_error: bool = False) -> Any:
    logger = get_run_logger()
    ch = ClickHouseHTTP.from_env()
    results: dict[str, str] = {}
    for month in months_between(start, end):
        if not force and month_complete(ch, month):
            results[month] = "skipped: complete"
            logger.info(f"BACKFILL {month} skipped: already complete")
            continue
        try:
            process_month(month)
            results[month] = "done"
            logger.info(f"BACKFILL {month} done")
        except Exception as err:
            results[month] = f"failed: {str(err).splitlines()[0]}"
            logger.error(f"BACKFILL {month} failed: {str(err).splitlines()[0]}")
            if not continue_on_error:
                break
    done = sum(v == "done" for v in results.values())
    skipped = sum(v.startswith("skipped") for v in results.values())
    failed = [m for m, v in results.items() if v.startswith("failed")]
    logger.info(f"BACKFILL summary: done={done} skipped={skipped} failed={failed}")
    if failed:
        raise RuntimeError(f"backfill failed for {failed}")
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Backfill months with Prefect (FR-PF2).")
    parser.add_argument("--from", dest="start", required=True)
    parser.add_argument("--to", dest="end", required=True)
    parser.add_argument("--force", action="store_true", help="reprocess complete months")
    parser.add_argument("--continue-on-error", action="store_true")
    args = parser.parse_args()
    backfill(args.start, args.end, force=args.force, continue_on_error=args.continue_on_error)


if __name__ == "__main__":
    main()
