import csv
import io
import json
from pathlib import Path

import pytest

from tools import site
from tools.site import (
    bar_chart,
    build,
    clean_measure,
    column_chart,
    compact,
    exact_flow,
    growth_rows,
    measure_section,
    month_label,
    nice_max,
    stacked_bar_chart,
    tour_section,
    tuning,
    variant_name,
)

MONTHS = [
    {"month": "2013-01", "games": 121332, "silver": 121332, "quarantined": 0,
     "clickhouse": 121332, "clickhouse_reconciled": True},
    {"month": "2013-02", "games": 123961, "silver": 123960, "quarantined": 1,
     "clickhouse": None, "clickhouse_reconciled": False},
    {"month": "2026-10", "games": 95395628, "silver": 95395580, "quarantined": 48,
     "clickhouse": 95395580, "clickhouse_reconciled": True},
]  # fmt: skip
HEAD = (
    '"bench_id","experiment","variant","month","stage","games","raw_bytes","seconds",'
    '"games_per_s","raw_mib_per_s","peak_disk_ratio","config","measured_at"\n'
)
BENCH = HEAD + (
    '"a","BM-4","cores=3","2026-10","bronze",1,1,50,1,1,\\N,"{}","2026-12-01 11:00:00"\n'
    '"a","BM-4","cores=3","2026-10","silver",1,1,48,1,1,\\N,"{}","2026-12-01 11:00:00"\n'
    '"a","BM-4","cores=3","2026-10","annotations",1,1,30,1,1,\\N,"{}","2026-12-01 11:00:00"\n'
    '"a","BM-4","cores=3","2026-10","slice",1,1,128,1,1,\\N,"{}","2026-12-01 11:00:00"\n'
    '"b","BM-4","cores=2","2026-10","bronze",1,1,80,1,1,\\N,"{}","2026-12-01 10:00:00"\n'
    '"b","BM-4","cores=2","2026-10","silver",1,1,70,1,1,\\N,"{}","2026-12-01 10:00:00"\n'
    '"b","BM-4","cores=2","2026-10","annotations",1,1,50,1,1,\\N,"{}","2026-12-01 10:00:00"\n'
    '"d","BM-1","baseline","2013-01","bronze",1,1,999,1,1,\\N,"{}","2026-11-24 10:00:00"\n'
)
RECON = (
    "month,stage,expected,actual,quarantined,reconciled,checked_at\n"
    "2026-10,source,95395628,95395628,0,true,t\n"
    "2026-10,bronze,95395628,95395628,0,true,t\n"
    "2026-10,bronze:s00,13000000,13000000,0,true,t\n"
    "2026-10,silver,95395628,95395580,48,true,t\n"
    "2026-10,clickhouse,95395580,95395580,0,true,t\n"
)
MEASURE = {
    "month": "2026-09",
    "exit_code": 0,
    "minutes": 150.0,
    "peak_mib": {"lichess-spark-worker-1-1": 3400, "lichess-clickhouse-1": 1000},
    "min_mem_available_mib": 1300,
    "oom_kills": [],
    "peak_disk_ratio": 1.4,
}


def rows(text: str) -> list[dict[str, str]]:
    return list(csv.DictReader(io.StringIO(text)))


@pytest.fixture
def results(tmp_path: Path) -> Path:
    summary = {"games_reconciled": 95640921, "months_reconciled": 3, "months": MONTHS}
    (tmp_path / "summary.json").write_text(json.dumps(summary))
    (tmp_path / "benchmark_results.csv").write_text(BENCH)
    (tmp_path / "reconciliation.csv").write_text(RECON)
    (tmp_path / "gates.json").write_text(
        json.dumps({"dashboards_p95_ms": 44, "dashboards_games": 134900000, "live_p95_s": 1.27})
    )
    (tmp_path / "measure").mkdir()
    (tmp_path / "measure" / "2026-09.json").write_text(json.dumps(MEASURE))
    return tmp_path


def test_compact_labels() -> None:
    assert [compact(v) for v in (0, 500_000, 1_000_000, 2_500_000, 10_000_000)] == [
        "0", "500k", "1M", "2.5M", "10M"
    ]  # fmt: skip
    assert compact(95_395_628) == "95.4M"
    assert compact(121_332) == "121k"


def test_month_label() -> None:
    assert month_label("2026-10") == "Oct 2026"
    assert month_label("2013-01") == "Jan 2013"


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
    assert svg.startswith('<div class="chart">')


def test_bar_chart_longest_bar_fills_plot() -> None:
    svg = bar_chart([("x", 50.0, "50 s"), ("y", 100.0, "100 s")], "s", width=500)
    assert 'width="150.0"' in svg  # plot width 500 - 200 - 150
    assert 'width="75.0"' in svg


def test_stacked_bar_chart_segments_and_total() -> None:
    svg = stacked_bar_chart([("a", [60.0, 40.0], "100 s")], ["x", "y"], "s", width=490)
    # plot width 490 - 200 - 90 = 200; each segment leaves a 2px gap
    assert 'class="s1" x="200.0" y="9" width="118.0"' in svg
    assert 'class="s2" x="320.0" y="9" width="78.0"' in svg
    assert "<title>a, y: 40 s</title>" in svg
    assert ">100 s</text>" in svg


def test_tuning_stacks_stages_in_measured_order() -> None:
    out = tuning(rows(BENCH))
    assert out.index(">2 cores<") < out.index(">3 cores<")
    assert ">200 s</text>" in out  # 80 + 70 + 50
    assert ">128 s</text>" in out
    assert "999" not in out  # BM-1 is not part of this chart
    assert "<th>Clock and eval stats</th>" in out  # table view
    assert tuning([]) == "<p class=note>No BM-4 results yet.</p>"


def test_growth_rows_januaries_then_largest() -> None:
    labels = [label for label, _, _ in growth_rows(MONTHS)]
    assert labels == ["Jan 2013", "Oct 2026"]


def test_exact_flow_checks_every_layer() -> None:
    out = exact_flow(rows(RECON), "2026-10")
    assert out.count('class="step"') == 4
    assert "95,395,580" in out
    assert "+ 48 quarantined" in out
    assert "bronze:s00" not in out
    assert exact_flow(rows(RECON), "2013-01") == ""


def test_clean_measure_skips_failed_and_oom_runs(results: Path) -> None:
    m = results / "measure"
    (m / "2026-11.json").write_text(json.dumps({**MEASURE, "month": "2026-11", "oom_kills": ["x"]}))
    (m / "2026-12.json").write_text(json.dumps({**MEASURE, "month": "2026-12", "exit_code": 2}))
    (m / "2017-01.json").write_text(json.dumps({**MEASURE, "month": "2017-01"}))
    picked = clean_measure(results)
    assert picked is not None
    assert picked["month"] == "2026-09"


def test_measure_section(results: Path) -> None:
    out = measure_section(clean_measure(results))
    assert "1.4\N{MULTIPLICATION SIGN}" in out
    assert "1,300 MiB" in out
    assert ">spark-worker-1<" in out
    assert out.index("spark-worker-1") < out.index(">clickhouse<")
    assert "2.5 h" in out
    assert measure_section(None) == ""


def test_build_page(results: Path) -> None:
    page = build(results, results / "no-media")
    assert "95,640,921" in page  # hero
    assert "95.4M" in page  # largest month tile
    assert "(Oct 2026)" in page
    assert "49 quarantined" in page
    assert "44 ms" in page
    assert "1.27 s" in page
    assert "786\N{MULTIPLICATION SIGN} more games per month than in Jan 2013" in page
    assert "Every game accounted for" in page
    assert "A full month inside" in page
    assert page.count("<tr><td>20") == 3  # the reconciliation table
    assert page.count("✓ equal</span>") == 2


def test_build_without_optional_files(results: Path) -> None:
    for name in ("benchmark_results.csv", "reconciliation.csv", "gates.json"):
        (results / name).unlink()
    (results / "measure" / "2026-09.json").unlink()
    page = build(results, results / "no-media")
    assert "No BM-4 results yet." in page
    assert "Every game accounted for" not in page
    assert "A full month inside" not in page
    assert " ms</div>" not in page


def test_main_writes_site(results: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    media = tmp_path / "media"
    media.mkdir()
    (media / "lichess-tour.mp4").write_bytes(b"mp4")
    monkeypatch.setattr(site, "RESULTS", results)
    monkeypatch.setattr(site, "MEDIA", media)
    monkeypatch.setattr("sys.argv", ["site", "--out", str(tmp_path / "out")])
    site.main()
    page = (tmp_path / "out" / "index.html").read_text()
    assert page.startswith("<!DOCTYPE html>")
    assert 'src="lichess-tour.mp4"' in page
    assert (tmp_path / "out" / ".nojekyll").exists()
    assert (tmp_path / "out" / "lichess-tour.mp4").read_bytes() == b"mp4"
    assert not (tmp_path / "out" / "tour-poster.jpg").exists()


def test_tour_section(tmp_path: Path) -> None:
    assert tour_section(tmp_path) == ""
    (tmp_path / "lichess-tour.mp4").write_bytes(b"")
    out = tour_section(tmp_path)
    assert '<h2 id="tour">' in out
    assert "poster=" not in out
    (tmp_path / "tour-poster.jpg").write_bytes(b"")
    assert 'poster="tour-poster.jpg"' in tour_section(tmp_path)


def test_build_from_committed_results() -> None:
    page = build()
    assert "<svg" in page
    assert "</html>" in page
