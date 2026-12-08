from typing import Any

from tools.tour import CAPTION_JS, QUERY, Scene, play_url, run_tour, scenes

ENV = {
    "SUPERSET_PORT": "1",
    "PREFECT_PORT": "2",
    "SPARK_MASTER_UI_PORT": "3",
    "CLICKHOUSE_HTTP_PORT": "4",
    "CLICKHOUSE_USER": "lichess",
    "CLICKHOUSE_PASSWORD": "p&w",
    "SUPERSET_ADMIN_USER": "admin",
    "SUPERSET_ADMIN_PASSWORD": "pw",
}


class FakeLocator:
    def __init__(self, page: "FakePage", sel: str) -> None:
        self.page, self.sel = page, sel

    @property
    def first(self) -> "FakeLocator":
        return self

    def fill(self, value: str) -> None:
        self.page.calls.append(("fill", self.sel, value))


class FakeKeyboard:
    def __init__(self, page: "FakePage") -> None:
        self.page = page

    def press(self, key: str) -> None:
        self.page.calls.append(("press", key))

    def type(self, text: str, delay: int = 0) -> None:
        self.page.calls.append(("type", text))


class FakeMouse:
    def __init__(self, page: "FakePage") -> None:
        self.page = page

    def wheel(self, dx: float, dy: float) -> None:
        self.page.scrolled += dy


class FakePage:
    def __init__(self, fail_on: str = "", login_fails: bool = False) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.fail_on, self.login_fails = fail_on, login_fails
        self.scrolled = 0.0
        self.keyboard, self.mouse = FakeKeyboard(self), FakeMouse(self)

    def goto(self, url: str, **_: Any) -> None:
        if self.fail_on and self.fail_on in url:
            raise RuntimeError(f"net::ERR_CONNECTION_REFUSED at {url}\nmore")
        self.calls.append(("goto", url))

    def locator(self, sel: str) -> FakeLocator:
        return FakeLocator(self, sel)

    def wait_for_url(self, *_: Any, **__: Any) -> None:
        if self.login_fails:
            raise TimeoutError("still on /login")

    def wait_for_timeout(self, ms: float) -> None:
        pass

    def evaluate(self, js: str, arg: str) -> None:
        self.calls.append(("caption", arg))

    def click(self, sel: str) -> None:
        self.calls.append(("click", sel))

    def fill(self, sel: str, value: str) -> None:
        self.calls.append(("fill", sel, value))


def test_scene_order_and_urls() -> None:
    plan = scenes(ENV, site="https://site/")
    assert [s.name for s in plan] == [
        "site", "login", "dashboard-lichess-engagement", "dashboard-lichess-openings",
        "dashboard-lichess-outcomes", "prefect", "spark", "clickhouse", "end",
    ]  # fmt: skip
    assert plan[1].url == "http://localhost:1/login/"
    assert plan[2].url == "http://localhost:1/superset/dashboard/lichess-engagement/"
    assert plan[5].url == "http://localhost:2/runs"
    assert plan[6].url == "http://localhost:3"


def test_play_url_signs_in_through_the_url() -> None:
    assert play_url(ENV) == "http://localhost:4/play?user=lichess&password=p%26w"


def test_tour_plays_every_scene() -> None:
    page = FakePage()
    log: list[str] = []
    played = run_tour(page, scenes(ENV, site="https://site/"), ENV, log.append)
    assert played == 8  # every scene but the login
    assert ("fill", "#username, input[name=username]", "admin") in page.calls
    assert ("type", QUERY) in page.calls
    assert ("click", "#run") in page.calls
    captions = [c[1] for c in page.calls if c[0] == "caption"]
    assert len(captions) == 8
    assert page.scrolled > 3000


def test_failed_scene_is_skipped_not_fatal() -> None:
    page = FakePage(fail_on="localhost:2")
    log: list[str] = []
    assert run_tour(page, scenes(ENV, site="https://site/"), ENV, log.append) == 7
    assert "TOUR prefect skipped: net::ERR_CONNECTION_REFUSED at http://localhost:2/runs" in log


def test_dashboards_skipped_when_login_fails() -> None:
    page = FakePage(login_fails=True)
    log: list[str] = []
    assert run_tour(page, scenes(ENV, site="https://site/"), ENV, log.append) == 5
    assert sum("not signed in to Superset" in line for line in log) == 3


def test_caption_script_is_one_function() -> None:
    assert CAPTION_JS.startswith("text => {")
    assert Scene("x", "u", "c").seconds == 6.0


def test_convert_to_mp4_that_plays_everywhere() -> None:
    from pathlib import Path

    from tools.tour import convert_cmd

    cmd = convert_cmd("ffmpeg", Path("in.webm"), Path("out.mp4"), 1.234)
    assert cmd[0] == "ffmpeg"
    assert cmd[cmd.index("-ss") + 1] == "1.23"  # skips the blank first page
    assert cmd.index("-ss") < cmd.index("-i")
    assert cmd[cmd.index("-c:v") + 1] == "libx264"
    assert cmd[cmd.index("-pix_fmt") + 1] == "yuv420p"  # QuickTime needs 4:2:0
    assert cmd[-1] == "out.mp4"
