"""Refuse to start a Spark job unless the machine can actually run it.

Checks, each failing in seconds with the fix printed:
  1. no other Docker Compose project is running (they share the Docker VM's memory),
     except those listed in PREFLIGHT_ALLOW_PROJECTS (comma-separated; the memory check
     still applies to them),
  2. the Docker VM has at least PREFLIGHT_MIN_AVAILABLE_MIB available,
  3. the Spark master has all workers ALIVE, no cores in use and no running application,
  4. the host disk holding DATA_DIR (the Mac's disk, which also backs Docker's sparse disk
     image) has at least PREFLIGHT_MIN_FREE_DISK_GIB free (ADR-013).

    uv run python -m tools.preflight
"""

import json
import os
import shutil
import subprocess
import sys
import urllib.request
from typing import Any

PROJECT = "lichess"
DEFAULT_MIN_AVAILABLE_MIB = 5000
DEFAULT_MIN_FREE_DISK_GIB = 15
EXPECTED_WORKERS = 2


def other_projects(labels: list[str], allowed: set[str] | None = None) -> list[str]:
    allowed = allowed or set()
    return sorted({p for p in labels if p and p != PROJECT and p not in allowed})


def memory_problem(available_mib: int, minimum: int) -> str | None:
    if available_mib < minimum:
        return f"Docker VM has {available_mib} MiB available, need {minimum} MiB"
    return None


def disk_problem(free_gib: float, minimum: float) -> str | None:
    if free_gib < minimum:
        return f"host disk has {free_gib:.1f} GiB free, need {minimum:.0f} GiB (ADR-013)"
    return None


def spark_problems(master: dict[str, Any], expected_workers: int) -> list[str]:
    problems = []
    alive = [w for w in master.get("workers", []) if w.get("state") == "ALIVE"]
    if len(alive) < expected_workers:
        problems.append(f"{len(alive)}/{expected_workers} Spark workers ALIVE")
    busy = sum(w.get("coresused", 0) for w in alive)
    if busy:
        problems.append(f"{busy} Spark cores already in use")
    for app in master.get("activeapps", []):
        problems.append(f"Spark app still running: {app.get('name')} ({app.get('id')})")
    return problems


def _docker(*args: str) -> str:
    return subprocess.run(["docker", *args], capture_output=True, text=True, check=True).stdout


def main() -> None:
    failures: list[str] = []

    labels = _docker("ps", "--format", '{{.Label "com.docker.compose.project"}}').splitlines()
    allowed = {
        p.strip() for p in os.environ.get("PREFLIGHT_ALLOW_PROJECTS", "").split(",") if p.strip()
    }
    others = other_projects(labels, allowed)
    if others:
        stop = " ".join(
            f"$(docker ps -q --filter label=com.docker.compose.project={p})" for p in others
        )
        failures.append(f"other Compose projects running: {others}\n    fix: docker stop {stop}")

    meminfo = _docker("run", "--rm", "alpine:3.20", "cat", "/proc/meminfo")
    available_kib = next(
        int(line.split()[1]) for line in meminfo.splitlines() if line.startswith("MemAvailable:")
    )
    minimum = int(os.environ.get("PREFLIGHT_MIN_AVAILABLE_MIB", DEFAULT_MIN_AVAILABLE_MIB))
    if problem := memory_problem(available_kib // 1024, minimum):
        failures.append(problem)

    free_gib = shutil.disk_usage(os.environ.get("DATA_DIR", ".")).free / 2**30
    min_disk = float(os.environ.get("PREFLIGHT_MIN_FREE_DISK_GIB", DEFAULT_MIN_FREE_DISK_GIB))
    if problem := disk_problem(free_gib, min_disk):
        failures.append(problem)

    port = os.environ.get("SPARK_MASTER_UI_PORT", "28080")
    try:
        with urllib.request.urlopen(f"http://localhost:{port}/json/", timeout=5) as resp:
            master = json.load(resp)
        failures.extend(spark_problems(master, EXPECTED_WORKERS))
    except OSError as err:
        failures.append(f"Spark master not reachable on :{port} ({err}); run make up")

    if failures:
        print("PREFLIGHT FAILED")
        for f in failures:
            print(f"  - {f}")
        sys.exit(1)
    print(
        f"PREFLIGHT OK: no other projects, {available_kib // 1024} MiB available, "
        f"{free_gib:.0f} GiB disk free, Spark idle"
    )


if __name__ == "__main__":
    main()
