"""DQ-17: after `make destroy`, nothing of this project may be left (ADR-018).

Checks Docker for containers and volumes of the lichess Compose project (or named lichess-*),
images named lichess/*, and the data/ folder. Prints what is left and exits non-zero if
anything is; prints the Mac's free disk either way.

    uv run python -m tools.destroy_check
"""

import os
import shutil
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

PROJECT = "lichess"

Docker = Callable[..., str]


def docker(*args: str) -> str:
    return subprocess.run(["docker", *args], capture_output=True, text=True, check=True).stdout


def leftovers(run: Docker = docker, data_dir: Path = Path("data")) -> list[str]:
    left = []
    label = f"label=com.docker.compose.project={PROJECT}"
    for name in run("ps", "-a", "--filter", label, "--format", "{{.Names}}").split():
        left.append(f"container {name}")
    for name in run("ps", "-a", "--filter", f"name=^{PROJECT}-", "--format", "{{.Names}}").split():
        if f"container {name}" not in left:
            left.append(f"container {name}")
    for name in run("volume", "ls", "--filter", label, "--format", "{{.Name}}").split():
        left.append(f"volume {name}")
    for name in run("images", "--format", "{{.Repository}}:{{.Tag}}").split():
        if name.startswith(f"{PROJECT}/"):
            left.append(f"image {name}")
    if data_dir.exists():
        left.append(f"folder {data_dir}/")
    return left


def main() -> None:
    left = leftovers(data_dir=Path(os.environ.get("DATA_DIR", "data")))
    free = shutil.disk_usage(".").free / 2**30
    if left:
        print(f"DESTROY CHECK FAILED (DQ-17): {len(left)} left")
        for item in left:
            print(f"  - {item}")
        print(f"disk free: {free:.1f} GiB")
        sys.exit(1)
    print(f"DESTROY CHECK OK (DQ-17): nothing of this project left; disk free: {free:.1f} GiB")


if __name__ == "__main__":
    main()
