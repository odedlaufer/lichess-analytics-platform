import json
from pathlib import Path

import pytest

from tools import site
from tools.site import bar_chart, build, column_chart, compact, nice_max, variant_name

MONTHS = [
    {"month": "2013-01", "games": 121332, "silver": 121332, "quarantined": 0,
     "clickhouse": 121332, "clickhouse_reconciled": True},
    {"month": "2013-02", "games": 123961, "silver": 123960, "quarantined": 1,
     "clickhouse": None, "clickhouse_reconciled": False},
    {"month": "2026-10", "games": 95395628, "silver": 95395580, "quarantined": 48,
     "clickhouse": 95395580, "clickhouse_reconciled": True},
]  # fmt: skip
BENCH = (
    '"bench_id","experiment","variant","month","stage","games","raw_bytes","seconds",'
    '"games_per_s","raw_mib_per_s","peak_disk_ratio","config","measured_at"\n'
    '"a","BM-4","cores=3","2026-10","slice",1,1,130,1,22.1,\\N,"{}","2026-12-01 11:00:00"\n'
    '"b","BM-4","cores=2","2026-10","slice",1,1,200,1,14.4,\\N,"{}","2026-12-01 10:00:00"\n'
    '"c","BM-4","cores=2","2026-10","bronze",1,1,90,1,30,\\N,"{}","2026-12-01 10:00:00"\n'
    '"d","BM-1","baseline","2013-01","slice",1,1,999,1,1,\\N,"{}","2026-11-24 10:00:00"\n'
)


@pytest.fixture
def results(tmp_path: Path) -> Path:
    summary = {"games_reconciled": 95640921, "months_reconciled": 3, "months": MONTHS}
    (tmp_path / "summary.json").write_text(json.dumps(summary))
    (tmp_path / "benchmark_results.csv").write_text(BENCH)
    return tmp_path


def test_compact_axis_labels() -> None:
    assert [compact(v) for v in (0, 500_000, 1_000_000, 2_500_000, 10_000_000)] == [
        "0", "500k", "1M", "2.5M", "10M"
    ]  # fmt: skip


def test_nice_max_rounds_up() -> None:
    assert nice_max(9_433_412) == 10_000_000
    assert nice_max(2_100_000) == 2_500_000
    assert nice_max(150) == 200
    assert nice_max(0) == 1.0


def test_variant_name() -> None:
    assert variant_name("cores=3") == "3 cores"
    assert variant_name("cores=3 no-write-sort") == "3 cores, no write sort"
    assert variant_name("cores=3 budget") == "3 cores, + memory budget"
    assert variant_name("cores=3 other") == "3 cores, other"


def test_column_chart_one_bar_per_point_with_tooltip() -> None:
    svg = column_chart([("2013", 1.0, "a <1>"), ("", 2.0, "b")], "games")
    assert svg.count('class="bar"') == 2
    assert "<title>a &lt;1&gt;</title>" in svg
    assert ">2013</text>" in svg


def test_bar_chart_longest_bar_fills_plot() -> None:
    svg = bar_chart([("x", 50.0, "50 s"), ("y", 100.0, "100 s")], "s", width=500)
    assert 'width="150.0"' in svg  # plot width 500 - 200 - 150
    assert 'width="75.0"' in svg


def test_build_page(results: Path) -> None:
    page = build(results)
    assert "95,640,921" in page  # games reconciled tile
    assert "95,395,628" in page  # largest month
    assert "(2026-10)" in page
    assert ">49<" in page  # quarantined total
    assert page.count("<tr><td>") == 3
    assert page.count("✓ equal") == 2
    # early-months chart: 2013 only; tuning chart: BM-4 slices in measured order
    assert page.count('rx="1.5"') == 2
    assert page.index(">2 cores<") < page.index(">3 cores<")
    assert "999 s" not in page
    assert "90 s" not in page


def test_build_without_benchmarks(results: Path) -> None:
    (results / "benchmark_results.csv").unlink()
    assert "No BM-4 results yet." in build(results)


def test_main_writes_site(results: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(site, "RESULTS", results)
    monkeypatch.setattr("sys.argv", ["site", "--out", str(tmp_path / "out")])
    site.main()
    assert (tmp_path / "out" / "index.html").read_text().startswith("<!DOCTYPE html>")
    assert (tmp_path / "out" / ".nojekyll").exists()


def test_build_from_committed_results() -> None:
    page = build()
    assert "<svg" in page
    assert "</html>" in page
