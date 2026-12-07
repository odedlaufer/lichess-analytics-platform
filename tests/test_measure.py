import subprocess
from pathlib import Path

import pytest

from tools.measure import (
    PROBE,
    Sampler,
    container_key,
    kernel_oom_lines,
    mib,
    new_lines,
    report,
    summary,
    vm_used_bytes,
)


def done(stdout: str = "", code: int = 0) -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess([], code, stdout, "")


@pytest.mark.parametrize(
    ("usage", "expected"),
    [
        ("1.393GiB / 3GiB", 1.393 * 1024),
        ("63.84MiB / 1GiB", 63.84),
        ("512KiB / 1GiB", 0.5),
        ("0B / 0B", 0.0),
        ("2.5GB / 8GB", 2.5 * 1024),
        ("100kB / 1GB", 100 / 1024),
    ],
)
def test_mib_parses_docker_stats_units(usage: str, expected: float) -> None:
    assert mib(usage) == pytest.approx(expected)


def test_mib_rejects_garbage() -> None:
    with pytest.raises(ValueError, match="unrecognised"):
        mib("-- / --")


def test_one_shot_containers_share_one_key() -> None:
    assert container_key("lichess-spark-submit-run-3f2a9c01b7e4") == "lichess-spark-submit-run"
    assert container_key("lichess-spark-worker-1-1") == "lichess-spark-worker-1-1"


DF = (
    "Filesystem 1024-blocks Used Available Capacity Mounted on\n"
    "overlay 100000000 {} 50000000 50% /\n"
)


class FakeDocker:
    def __init__(self, rounds: list[tuple[int, str]], used_kib: list[int] | None = None) -> None:
        self.rounds, self.i = rounds, 0
        self.used_kib = used_kib
        self.calls: list[list[str]] = []

    def __call__(self, cmd: list[str]) -> subprocess.CompletedProcess[str]:
        self.calls.append(cmd)
        if cmd[:2] == ["docker", "exec"] and "df" in cmd:
            return done(DF.format(self.used_kib[self.i - 1])) if self.used_kib else done("", 1)
        if cmd[:2] == ["docker", "exec"]:
            return done(f"MemTotal: 12235344 kB\nMemAvailable: {self.rounds[self.i][0]} kB\n")
        if cmd[:2] == ["docker", "stats"]:
            out = self.rounds[self.i][1]
            self.i += 1
            return done(out)
        return done()


def test_sampler_keeps_peaks_min_available_and_writes_samples(tmp_path: Path) -> None:
    d = FakeDocker(
        [
            (
                7_000 * 1024,
                "lichess-seaweedfs-1\t500MiB / 2GiB\nlichess-spark-submit-run-aa11\t1GiB / 2GiB\n",
            ),
            (4_000 * 1024, f"lichess-seaweedfs-1\t1.5GiB / 2GiB\n{PROBE}\t1MiB / 11GiB\n"),
            (
                6_000 * 1024,
                "lichess-seaweedfs-1\t900MiB / 2GiB\n"
                "lichess-spark-submit-run-bb22\t1.5GiB / 2GiB\nbad\t-- / --\n--\t0B / 0B\n",
            ),
        ]
    )
    s = Sampler(tmp_path / "m.tsv", run=d)
    s.path.write_text("header\n")
    for _ in range(3):
        s.sample()
    assert s.peaks == {"lichess-seaweedfs-1": 1536.0, "lichess-spark-submit-run": 1536.0}
    assert s.min_available == 4_000
    assert s.samples == 3
    assert PROBE not in s.path.read_text()
    assert len(s.path.read_text().splitlines()) == 1 + 5


def test_sampler_start_and_stop_manage_the_probe(tmp_path: Path) -> None:
    d = FakeDocker([(5_000 * 1024, "")] * 1000)
    s = Sampler(tmp_path / "logs" / "m.tsv", run=d, interval_s=0.01)
    s.start()
    s.stop()
    assert ["docker", "rm", "-f", PROBE] in d.calls
    assert any(c[:3] == ["docker", "run", "-d"] for c in d.calls)
    assert d.calls[-1] == ["docker", "rm", "-f", PROBE]
    assert (tmp_path / "logs" / "m.tsv").read_text().startswith("time\t")


def test_kernel_log_oom_lines_and_unreadable_log() -> None:
    log = "ok\n[ 9.1] Out of memory: Killed process 42 (java)\nfine\n"
    assert kernel_oom_lines(lambda c: done(log)) == [
        "[ 9.1] Out of memory: Killed process 42 (java)"
    ]
    assert kernel_oom_lines(lambda c: done("", 1)) is None


def test_only_ooms_new_during_the_run_are_reported() -> None:
    assert new_lines(["old"], ["old", "new"]) == ["new"]
    assert new_lines(None, ["x"]) is None


def test_report_shows_everything(tmp_path: Path) -> None:
    s = Sampler(tmp_path / "m.tsv", run=FakeDocker([]))
    s.peaks, s.min_available, s.samples = {"a": 1000.4, "b": 2000.0}, 3500, 12
    out = report(summary("2017-01", "month-sliced", 0, 600, s, [], 40.04))
    assert "exit 0, 10.0 min" in out
    assert "sum of peaks                         3000" in out
    assert "lowest MemAvailable in the Docker VM: 3500 MiB" in out
    assert "OOM kills during the run: 0" in out
    assert "disk free: 40.0 GiB" in out
    unreadable = report(summary("2017-01", "month-sliced", 2, 60, s, None, 1.0))
    assert "kernel log not readable" in unreadable


def test_vm_used_bytes_from_df() -> None:
    assert vm_used_bytes(DF.format(2048)) == 2048 * 1024
    assert vm_used_bytes("") is None
    assert vm_used_bytes("Filesystem\noverlay x y z") is None


def test_disk_growth_is_the_peak_over_the_start_and_gives_the_gate_ratio(tmp_path: Path) -> None:
    gib = 2**30
    rounds = [(5_000 * 1024, "")] * 3
    used = [10 * 2**20, 40 * 2**20, 25 * 2**20]  # KiB: 10 GiB, 40 GiB, 25 GiB
    frees = iter([100 * gib, 70 * gib, 90 * gib])
    s = Sampler(tmp_path / "m.tsv", run=FakeDocker(rounds, used), free=lambda: next(frees))
    s.path.write_text("header\n")
    for _ in range(3):
        s.sample()
    out = summary("2026-11", "month-sliced", 0, 60, s, [], 50.0, compressed_bytes=25 * gib)
    assert (out["vm_disk_growth_gib"], out["host_disk_growth_gib"]) == (30.0, 30.0)
    assert out["peak_disk_ratio"] == 1.2
    text = report(out)
    assert "peak disk growth: Docker VM 30.0 GiB, this machine 30.0 GiB" in text
    assert "peak disk / compressed size: 1.2 (of 25.0 GiB; gate < 1.5: OK)" in text


def test_no_ratio_without_the_compressed_size(tmp_path: Path) -> None:
    s = Sampler(tmp_path / "m.tsv", run=FakeDocker([(1024, "")]), free=lambda: 2**30)
    s.path.write_text("header\n")
    s.sample()
    out = summary("2026-11", "month-sliced", 0, 60, s, [], 1.0)
    assert out["vm_disk_growth_gib"] is None
    assert out["host_disk_growth_gib"] == 0.0
    assert out["peak_disk_ratio"] is None
    assert "gate" not in report(out)


def test_compressed_size_is_the_published_file(monkeypatch: pytest.MonkeyPatch) -> None:
    import httpx

    from tools import measure

    def head(url: str, **kw: object) -> httpx.Response:
        assert url.endswith("lichess_db_standard_rated_2026-09.pgn.zst")
        req = httpx.Request("HEAD", url)
        return httpx.Response(200, headers={"content-length": "30000000000"}, request=req)

    def down(url: str, **kw: object) -> httpx.Response:
        raise httpx.ConnectError("offline")

    monkeypatch.setattr(httpx, "head", head)
    assert measure.compressed_bytes("2026-09") == 30_000_000_000
    monkeypatch.setattr(httpx, "head", down)
    assert measure.compressed_bytes("2026-09") is None
