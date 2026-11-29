"""Visible progress and a hard time limit for every Spark job.

    with JobGuard(spark, "silver-2017-04", timeout_min=90):
        run(...)

- Every `interval_s` the driver prints one PROGRESS line (elapsed, active stages, tasks done
  of total), so a quiet terminal always means something is wrong.
- After `timeout_min` it prints WATCHDOG, cancels all Spark jobs and the block raises
  SystemExit with a clear reason (recorded as a failed run in ops.pipeline_runs).
"""

import threading
import time
from types import TracebackType
from typing import Literal

from pyspark.sql import SparkSession

DEFAULT_TIMEOUT_MIN = 90.0


def progress_line(spark: SparkSession, name: str, elapsed_s: float) -> str:
    tracker = spark.sparkContext.statusTracker()
    parts = []
    for sid in tracker.getActiveStageIds():
        info = tracker.getStageInfo(sid)
        if info is not None:
            parts.append(f"stage {sid} {info.numCompletedTasks}/{info.numTasks} tasks")
    stages = ", ".join(parts) if parts else "no active stage"
    return f"PROGRESS {name} {elapsed_s / 60:.1f} min: {stages}"


class JobGuard:
    def __init__(
        self,
        spark: SparkSession,
        name: str,
        timeout_min: float = DEFAULT_TIMEOUT_MIN,
        interval_s: float = 60.0,
    ) -> None:
        self.spark = spark
        self.name = name
        self.timeout_s = timeout_min * 60
        self.interval_s = interval_s
        self.timed_out = False
        self._stop = threading.Event()
        self._t0 = time.monotonic()
        self._thread = threading.Thread(target=self._watch, daemon=True)

    def _watch(self) -> None:
        while not self._stop.wait(self.interval_s):
            elapsed = time.monotonic() - self._t0
            print(progress_line(self.spark, self.name, elapsed), flush=True)
            if elapsed >= self.timeout_s:
                self.timed_out = True
                print(
                    f"WATCHDOG {self.name}: over {self.timeout_s / 60:g} min, cancelling",
                    flush=True,
                )
                self.spark.sparkContext.cancelAllJobs()
                return

    def __enter__(self) -> "JobGuard":
        self._t0 = time.monotonic()
        self._thread.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> Literal[False]:
        self._stop.set()
        if self.timed_out:
            raise SystemExit(
                f"{self.name}: stopped by watchdog after {self.timeout_s / 60:g} min"
            ) from exc
        return False
