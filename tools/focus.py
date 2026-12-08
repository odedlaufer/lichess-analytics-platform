"""Run only this project on Docker (a demo, or a heavy job), then give the machine back.

    make focus     stop every other running container (any project), remember which, start ours
    make unfocus   stop ours, start exactly the containers `make focus` stopped
    make open      open every UI of the platform in the browser

Other containers are stopped, never removed: their data and settings stay. The list lives in
data/focus/paused.json; a second `make focus` adds to it, so nothing is forgotten.

    uv run python -m tools.focus pause | resume | status | open
"""

import argparse
import json
import os
import subprocess
import sys
import webbrowser
from collections.abc import Callable
from pathlib import Path
from typing import Any

PROJECT = "lichess"
LINKS = (
    ("Superset dashboards", "SUPERSET_PORT", "28088", ""),
    ("Prefect flows", "PREFECT_PORT", "24200", ""),
    ("Spark master", "SPARK_MASTER_UI_PORT", "28080", ""),
    ("Spark History Server", "SPARK_HISTORY_UI_PORT", "28180", ""),
    ("ClickHouse SQL", "CLICKHOUSE_HTTP_PORT", "28123", "/play"),
)
SITE = "https://odedlaufer.github.io/lichess-analytics-platform/"

Docker = Callable[..., str]


def docker(*args: str) -> str:
    return subprocess.run(["docker", *args], capture_output=True, text=True, check=True).stdout


def running(run: Docker = docker) -> list[dict[str, str]]:
    """Running containers: id, name, compose project ('' for plain containers)."""
    out = run("ps", "--format", '{{.ID}}\t{{.Names}}\t{{.Label "com.docker.compose.project"}}')
    rows = []
    for line in out.splitlines():
        if line.strip():
            cid, name, project = [*line.split("\t"), "", ""][:3]
            rows.append({"id": cid, "name": name, "project": project})
    return rows


def others(rows: list[dict[str, str]]) -> list[dict[str, str]]:
    return [r for r in rows if r["project"] != PROJECT]


def merge(saved: list[dict[str, str]], new: list[dict[str, str]]) -> list[dict[str, str]]:
    """Paused list after another focus: earlier entries kept, new names added once."""
    names = {r["name"] for r in saved}
    return saved + [r for r in new if r["name"] not in names]


def state_path() -> Path:
    return Path(os.environ.get("DATA_DIR", "data")) / "focus" / "paused.json"


def load(path: Path) -> list[dict[str, str]]:
    if not path.exists():
        return []
    data: list[dict[str, str]] = json.loads(path.read_text())
    return data


def pause(path: Path, run: Docker = docker) -> list[dict[str, str]]:
    stop = others(running(run))
    # Save before stopping: if the stop is interrupted, unfocus still knows every container.
    paused = merge(load(path), stop)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(paused, indent=2))
    if stop:
        run("stop", *[r["name"] for r in stop])
    projects = sorted({r["project"] or "(no project)" for r in stop})
    print(f"FOCUS stopped {len(stop)} containers of other projects: {projects}")
    print(f"FOCUS remembered {len(paused)} containers in {path} (restart: make unfocus)")
    return stop


def resume(path: Path, run: Docker = docker) -> dict[str, Any]:
    paused = load(path)
    if not paused:
        print("UNFOCUS nothing to restart (no paused containers recorded)")
        return {"started": [], "missing": []}
    existing = set(run("ps", "-a", "--format", "{{.Names}}").split())
    start = [r["name"] for r in paused if r["name"] in existing]
    missing = [r["name"] for r in paused if r["name"] not in existing]
    if start:
        run("start", *start)
    path.unlink()
    projects = sorted({r["project"] or "(no project)" for r in paused if r["name"] in start})
    print(f"UNFOCUS restarted {len(start)} containers: {projects}")
    if missing:
        print(f"UNFOCUS {len(missing)} containers no longer exist (removed meanwhile): {missing}")
    return {"started": start, "missing": missing}


def urls() -> list[tuple[str, str]]:
    return [
        (label, f"http://localhost:{os.environ.get(var, default)}{suffix}")
        for label, var, default, suffix in LINKS
    ]


def links() -> list[str]:
    return [f"  {label:<22} {url}" for label, url in urls()]


def open_all(opener: Callable[[str], Any] = webbrowser.open) -> None:
    """The results site and every UI, one browser tab each (Superset first: the dashboards)."""
    for label, url in [*urls(), ("Results site", SITE)]:
        opener(url)
        print(f"OPEN {label:<22} {url}")


def status(path: Path, run: Docker = docker) -> None:
    rows = running(run)
    ours = sorted(r["name"] for r in rows if r["project"] == PROJECT)
    rest = others(rows)
    print(f"FOCUS {len(ours)} lichess containers running; {len(rest)} other containers running")
    if rest:
        print(f"  still running: {sorted(r['name'] for r in rest)}")
    print(f"  paused by focus: {len(load(path))} (restart: make unfocus)")
    print("\n".join(links()))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("action", choices=["pause", "resume", "status", "open"])
    args = parser.parse_args()
    path = state_path()
    try:
        if args.action == "open":
            open_all()
            return
        {"pause": pause, "resume": resume, "status": status}[args.action](path)
    except subprocess.CalledProcessError as err:
        print(f"docker {' '.join(err.cmd[1:3])} failed: {err.stderr.strip()}")
        sys.exit(1)


if __name__ == "__main__":
    main()
