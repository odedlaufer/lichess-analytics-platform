"""A guided video tour of the running platform (~1.5 min), for showing the project.

    make tour            # after make demo: ~/Downloads/lichess-tour.mp4   [SHOW=1: watch it]

Drives your installed Google Chrome through the results site, the Superset dashboards,
Prefect, the Spark UI and a live ClickHouse query, with a caption on each part. Playwright
records the browser itself (no screen recording, no macOS permission; it runs in the
background unless SHOW=1), and a bundled ffmpeg turns the recording into an H.264 .mp4 that
QuickTime, LinkedIn and GitHub play. Nothing is installed in the project: Playwright and
ffmpeg come from uv's cache, and the browser is the Chrome you already have.
"""

import argparse
import os
import shutil
import subprocess
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

SITE = "https://odedlaufer.github.io/lichess-analytics-platform/"
OUT = Path.home() / "Downloads" / "lichess-tour.mp4"
SIZE = {"width": 1440, "height": 900}
DASHBOARDS = (
    ("lichess-engagement", "Superset on ClickHouse: engagement, dashboards built from code"),
    ("lichess-openings", "Openings by rating band and time control"),
    ("lichess-outcomes", "Ratings and outcomes, queried live from ClickHouse"),
)
QUERY = """SELECT month, stage, expected, actual, quarantined, reconciled
FROM ops.reconciliation FINAL
WHERE stage IN ('source', 'bronze', 'silver', 'clickhouse')
ORDER BY month DESC, stage
LIMIT 16"""
CAPTION_JS = """text => {
  let el = document.getElementById('__tour_caption');
  if (!el) {
    el = document.createElement('div');
    el.id = '__tour_caption';
    el.style.cssText = 'position:fixed;left:32px;bottom:32px;z-index:2147483647;' +
      'max-width:70vw;padding:14px 22px;border-radius:12px;background:rgba(20,20,20,.86);' +
      'color:#fff;font:600 22px/1.35 system-ui,-apple-system,sans-serif;' +
      'box-shadow:0 6px 24px rgba(0,0,0,.25);pointer-events:none';
    document.body.appendChild(el);
  }
  el.textContent = text;
}"""


def port(var: str, default: str, env: dict[str, str] | None = None) -> str:
    return (env if env is not None else os.environ).get(var, default)


@dataclass
class Scene:
    name: str
    url: str
    caption: str
    seconds: float = 6.0
    scroll: int = 0  # pixels scrolled over the scene, in steps
    steps: list[str] = field(default_factory=list)


def scenes(env: dict[str, str] | None = None, site: str = SITE) -> list[Scene]:
    superset = f"http://localhost:{port('SUPERSET_PORT', '28088', env)}"
    return [
        Scene("site", site, "Every Lichess game, reconciled one by one: the results site",
              seconds=26, scroll=3200),
        Scene("login", f"{superset}/login/", "", seconds=0, steps=["login"]),
        *[
            Scene(f"dashboard-{slug}", f"{superset}/superset/dashboard/{slug}/", caption,
                  seconds=10, scroll=900, steps=["superset"])
            for slug, caption in DASHBOARDS
        ],
        Scene("prefect", f"http://localhost:{port('PREFECT_PORT', '24200', env)}/runs",
              "Prefect: every month is a flow run, with retries and Slack alerts", seconds=7),
        Scene("spark", f"http://localhost:{port('SPARK_MASTER_UI_PORT', '28080', env)}",
              "Spark standalone: 2 workers x 3 cores, inside a 12 GB Docker VM", seconds=6),
        Scene("clickhouse", play_url(env),
              "Every hand-off counted: source = bronze = silver + quarantine = ClickHouse",
              seconds=9, steps=["query"]),
        Scene("end", site, "github.com/odedlaufer/lichess-analytics-platform", seconds=5),
    ]  # fmt: skip


def run_tour(page: Any, plan: list[Scene], env: dict[str, str], log: Callable[[str], None]) -> int:
    """Play every scene; a scene that fails is logged and skipped. Returns scenes played."""
    played, signed_in = 0, False
    for s in plan:
        if "superset" in s.steps and not signed_in:
            log(f"TOUR {s.name} skipped: not signed in to Superset")
            continue
        try:
            page.goto(s.url, wait_until="domcontentloaded", timeout=30_000)
            if "login" in s.steps:
                login(page, env)
                signed_in = True
                log("TOUR signed in to Superset")
                continue
            page.wait_for_timeout(2500)  # let charts render
            if s.caption:
                page.evaluate(CAPTION_JS, s.caption)
            if "query" in s.steps:
                query(page)
            steps = max(1, int(s.seconds * 4))
            for _ in range(steps):
                if s.scroll:
                    page.mouse.wheel(0, s.scroll / steps)
                page.wait_for_timeout(250)
            played += 1
            log(f"TOUR {s.name} done")
        except Exception as err:
            log(f"TOUR {s.name} skipped: {str(err).splitlines()[0]}")
    return played


def login(page: Any, env: dict[str, str]) -> None:
    page.locator("#username, input[name=username]").first.fill(env["SUPERSET_ADMIN_USER"])
    page.locator("#password, input[name=password]").first.fill(env["SUPERSET_ADMIN_PASSWORD"])
    page.keyboard.press("Enter")
    page.wait_for_url(lambda url: "/login" not in url, timeout=20_000)


def play_url(env: dict[str, str] | None = None) -> str:
    """ClickHouse Play, signed in through the URL (the page then drops the password from it)."""
    e = env if env is not None else dict(os.environ)
    q = urlencode(
        {"user": e.get("CLICKHOUSE_USER", "default"), "password": e.get("CLICKHOUSE_PASSWORD", "")}
    )
    return f"http://localhost:{port('CLICKHOUSE_HTTP_PORT', '28123', e)}/play?{q}"


def query(page: Any) -> None:
    page.click("#query")
    page.fill("#query", "")
    page.keyboard.type(QUERY, delay=12)
    page.click("#run")
    page.wait_for_timeout(1500)


def convert_cmd(ffmpeg: str, src: Path, dst: Path, skip_s: float) -> list[str]:
    """WebM from Playwright -> H.264 .mp4 that plays everywhere; drops the blank first page."""
    return [
        ffmpeg, "-y", "-loglevel", "error", "-ss", f"{skip_s:.2f}", "-i", str(src),
        "-vf", "fps=30", "-c:v", "libx264", "-preset", "slow", "-crf", "18",
        "-pix_fmt", "yuv420p", "-movflags", "+faststart", str(dst),
    ]  # fmt: skip


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", type=Path, default=OUT)
    parser.add_argument("--show", action="store_true", help="show the browser while recording")
    parser.add_argument("--site", default=SITE)
    parser.add_argument("--only", nargs="*", help="scene names, e.g. site clickhouse")
    parser.add_argument("--browser-path", help="a Chromium binary instead of installed Chrome")
    args = parser.parse_args()

    import imageio_ffmpeg  # type: ignore[import-not-found,unused-ignore]
    from playwright.sync_api import sync_playwright  # type: ignore[import-not-found,unused-ignore]

    env = dict(os.environ)
    plan = [s for s in scenes(env, args.site) if not args.only or s.name in args.only]
    with tempfile.TemporaryDirectory() as tmp, sync_playwright() as pw:
        launch: dict[str, Any] = {"headless": not args.show}
        if args.browser_path:
            launch["executable_path"] = args.browser_path
        else:
            launch["channel"] = "chrome"
        browser = pw.chromium.launch(**launch)
        context = browser.new_context(
            viewport=SIZE, record_video_dir=tmp, record_video_size=SIZE, device_scale_factor=1
        )
        started = time.monotonic()
        page = context.new_page()
        page.goto(plan[0].url, wait_until="load")  # so the video does not open on a blank page
        skip = time.monotonic() - started
        played = run_tour(page, plan, env, print)
        video = Path(page.video.path())
        context.close()  # writes the video
        browser.close()
        args.out.parent.mkdir(parents=True, exist_ok=True)
        cmd = convert_cmd(imageio_ffmpeg.get_ffmpeg_exe(), video, args.out, skip)
        if subprocess.run(cmd).returncode != 0:
            fallback = args.out.with_suffix(".webm")
            shutil.copy(video, fallback)
            print(f"TOUR mp4 conversion failed; kept the WebM: {fallback}")
            return
    mib = args.out.stat().st_size / 2**20
    print(f"TOUR {played} scenes; video: {args.out} ({mib:.0f} MiB)")


if __name__ == "__main__":
    main()
