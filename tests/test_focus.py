import json
from pathlib import Path

import pytest

from tools.focus import SITE, links, merge, open_all, others, pause, resume, running, urls


class FakeDocker:
    def __init__(self, ps: str, all_names: str = "") -> None:
        self.ps, self.all_names = ps, all_names
        self.calls: list[tuple[str, ...]] = []

    def __call__(self, *args: str) -> str:
        self.calls.append(args)
        if args[:2] == ("ps", "-a"):
            return self.all_names
        if args[0] == "ps":
            return self.ps
        return ""


PS = (
    "a1\tlichess-clickhouse-1\tlichess\n"
    "b2\thdp-hapi-1\thdp\n"
    "c3\toncall-redis-1\toncall\n"
    "d4\tloose-container\t\n"
)


def test_running_parses_names_and_projects() -> None:
    rows = running(FakeDocker(PS))
    assert [r["project"] for r in rows] == ["lichess", "hdp", "oncall", ""]


def test_others_excludes_only_this_project() -> None:
    names = [r["name"] for r in others(running(FakeDocker(PS)))]
    assert names == ["hdp-hapi-1", "oncall-redis-1", "loose-container"]


def test_merge_keeps_earlier_and_adds_new_once() -> None:
    saved = [{"id": "1", "name": "a", "project": "p"}]
    new = [{"id": "9", "name": "a", "project": "p"}, {"id": "2", "name": "b", "project": "q"}]
    assert [r["name"] for r in merge(saved, new)] == ["a", "b"]


def test_pause_saves_then_stops_other_containers(tmp_path: Path) -> None:
    path = tmp_path / "focus" / "paused.json"
    d = FakeDocker(PS)
    pause(path, d)
    assert [r["name"] for r in json.loads(path.read_text())] == [
        "hdp-hapi-1",
        "oncall-redis-1",
        "loose-container",
    ]
    assert ("stop", "hdp-hapi-1", "oncall-redis-1", "loose-container") in d.calls


def test_second_pause_keeps_first_list(tmp_path: Path) -> None:
    path = tmp_path / "paused.json"
    pause(path, FakeDocker(PS))
    pause(path, FakeDocker("a1\tlichess-clickhouse-1\tlichess\ne5\tnew-one\tx\n"))
    assert len(json.loads(path.read_text())) == 4


def test_resume_starts_existing_reports_missing_and_clears(tmp_path: Path) -> None:
    path = tmp_path / "paused.json"
    pause(path, FakeDocker(PS))
    d = FakeDocker("", all_names="hdp-hapi-1\noncall-redis-1\nlichess-clickhouse-1\n")
    out = resume(path, d)
    assert out == {"started": ["hdp-hapi-1", "oncall-redis-1"], "missing": ["loose-container"]}
    assert ("start", "hdp-hapi-1", "oncall-redis-1") in d.calls
    assert not path.exists()


def test_resume_without_state_does_nothing(tmp_path: Path) -> None:
    d = FakeDocker("")
    assert resume(tmp_path / "paused.json", d) == {"started": [], "missing": []}
    assert d.calls == []


def test_links_use_configured_ports(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SUPERSET_PORT", "39999")
    assert any("http://localhost:39999" in line for line in links())


def test_open_all_opens_every_ui_and_the_site(capsys: pytest.CaptureFixture[str]) -> None:
    opened: list[str] = []
    open_all(opened.append)
    assert opened == [url for _, url in urls()] + [SITE]
    assert opened[0].startswith("http://localhost:")  # Superset first
    assert capsys.readouterr().out.count("OPEN ") == len(opened)
