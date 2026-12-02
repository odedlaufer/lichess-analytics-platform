import json
from collections.abc import Callable
from pathlib import Path

from tools.export_results import EXPORTS, SAMPLES_SQL, Table, export, records, summarize

RECON = (
    "month,stage,expected,actual,quarantined,reconciled,checked_at\n"
    "2017-01,bronze,10680708,10680708,0,true,2026-12-01 12:00:00.000\n"
    "2017-01,clickhouse,10680708,10680708,0,true,2026-12-01 15:00:00.000\n"
    "2017-01,silver,10680708,10680708,0,true,2026-12-01 12:00:00.000\n"
    "2017-01,source,10680708,10680708,0,true,2026-12-01 11:00:00.000\n"
    "2026-10,bronze,95395628,95395600,28,true,2026-12-01 21:00:00.000\n"
    "2026-10,silver,95395600,95395580,20,true,2026-12-01 21:00:00.000\n"
    "2026-10,source,95395628,95395628,0,true,2026-12-01 16:00:00.000\n"
    "2026-11,source,90000000,90000000,0,true,2026-12-02 10:00:00.000\n"
)
RUNS = (
    "run_id,job,month,status,started_at,finished_at,duration_s,rows_in,rows_out,"
    "rows_quarantined,bytes_in,bytes_out,shuffle_read_bytes,shuffle_write_bytes,spill_bytes,"
    "error,details\n"
    "a,bronze,2026-10,success,t,t,800,12918892,12918892,0,\\N,\\N,\\N,\\N,\\N,,{}\n"
    "b,bronze,2026-10,success,t,t,820,12959823,12959823,0,\\N,\\N,\\N,\\N,\\N,,{}\n"
    "c,bronze,2026-10,failed,t,t,758,12918892,0,12918892,\\N,\\N,\\N,\\N,\\N,boom,{}\n"
    "d,silver,2026-10,success,t,t,460,12918892,\\N,4,\\N,\\N,\\N,\\N,\\N,,{}\n"
    "e,slice,2026-10,success,t,t,100,1,1,0,\\N,\\N,\\N,\\N,\\N,,{}\n"
)
WAREHOUSE = "month,games\n2017-01,10680708\n"


def csv_rows(text: str) -> list[dict[str, str]]:
    import csv
    import io

    return list(csv.DictReader(io.StringIO(text)))


def test_summary_counts_reconciled_months_and_slice_throughput() -> None:
    s = summarize(csv_rows(RECON), csv_rows(RUNS), csv_rows(WAREHOUSE))
    assert s["months_reconciled"] == 2  # 2026-11 has only a source row
    assert s["games_reconciled"] == 10_680_708 + 95_395_628
    assert s["largest_month"] == "2026-10"
    jan = s["months"][0]
    assert jan == {
        "month": "2017-01",
        "games": 10_680_708,
        "silver": 10_680_708,
        "quarantined": 0,
        "clickhouse": 10_680_708,
        "clickhouse_reconciled": True,
    }
    oct_ = s["months"][1]
    assert (oct_["quarantined"], oct_["clickhouse"], oct_["clickhouse_reconciled"]) == (
        48,
        None,
        False,
    )
    bronze = [t for t in s["throughput"] if t["job"] == "bronze"]
    # two successful slices summed; the failed run is not counted
    assert bronze == [
        {
            "job": "bronze",
            "month": "2026-10",
            "rows": 12_918_892 + 12_959_823,
            "seconds": 1620.0,
            "rows_per_s": round((12_918_892 + 12_959_823) / 1620),
        }
    ]
    assert not [t for t in s["throughput"] if t["job"] in ("silver", "slice")]  # \N rows_out


def test_records_keep_multiline_fields_and_quotes_exactly() -> None:
    text = 'a,b\n1,"line one\nline ""two"""\n2,x\n'
    assert records(text) == ["a,b", '1,"line one\nline ""two"""', "2,x"]
    assert Table(text).rows[0][1] == {"a": "1", "b": 'line one\nline "two"'}


def fake_stack(answers: dict[str, str], samples: str = "month\n") -> Callable[[str], str]:
    sql_to_name = {sql + " FORMAT CSVWithNames": name for name, sql in EXPORTS.items()}
    return lambda sql: samples if sql == SAMPLES_SQL else answers[sql_to_name[sql]]


def test_export_writes_every_table_copies_measures_and_summarizes(tmp_path: Path) -> None:
    answers = {
        "reconciliation.csv": RECON,
        "pipeline_runs.csv": RUNS,
        "benchmark_results.csv": "bench_id\n",
        "dq_results.csv": "run_id\n",
        "warehouse_months.csv": WAREHOUSE,
    }
    logs = tmp_path / "logs"
    logs.mkdir()
    (logs / "measure-2026-10.json").write_text('{"month": "2026-10"}')
    out = tmp_path / "results"
    report = export(fake_stack(answers), out, logs)
    assert sorted(p.name for p in out.iterdir()) == sorted([*EXPORTS, "measure", "summary.json"])
    assert (out / "measure" / "2026-10.json").read_text() == '{"month": "2026-10"}\n'
    assert json.loads((out / "summary.json").read_text())["months_reconciled"] == 2
    assert report["summary.json"] == "2 months, 106,076,336 games"
    assert (out / "reconciliation.csv").read_text() == RECON
    # an empty stack later (after destroy) keeps the committed results
    empty = {name: text.splitlines()[0] + "\n" for name, text in answers.items()}
    again = export(fake_stack(empty), out, logs)
    assert again["reconciliation.csv"] == "8 rows (0 from the stack)"
    assert (out / "reconciliation.csv").read_text() == RECON
    assert (out / "pipeline_runs.csv").read_text() == RUNS


def test_a_demo_and_a_benchmark_add_to_history_without_replacing_it(tmp_path: Path) -> None:
    out, logs = tmp_path / "results", tmp_path / "logs"
    out.mkdir()
    (out / "reconciliation.csv").write_text(RECON)
    (out / "pipeline_runs.csv").write_text(RUNS)
    (out / "benchmark_results.csv").write_text("bench_id,stage,measured_at\nbm1,bronze,t1\n")
    (out / "dq_results.csv").write_text("check_id,month,checked_at\nDQ-03,2017-01,t1\n")
    (out / "warehouse_months.csv").write_text('month,games\n"",1069\n2017-01,10680708\n')
    stack = {
        # 2017-01 rerun completely (one slice now), 2026-10 only as a sample
        "reconciliation.csv": (
            "month,stage,expected,actual,quarantined,reconciled,checked_at\n"
            "2017-01,bronze,10680708,10680708,0,true,2026-12-02 12:00:00.000\n"
            "2017-01,silver,10680708,10680708,0,true,2026-12-02 12:00:00.000\n"
            "2017-01,source,10680708,10680708,0,true,2026-12-02 11:00:00.000\n"
            "2026-10,bronze,1300000,1300000,0,true,2026-12-02 13:00:00.000\n"
            "2026-10,silver,1300000,1300000,0,true,2026-12-02 13:00:00.000\n"
            "2026-10,source,1300000,1300000,0,true,2026-12-02 13:00:00.000\n"
        ),
        "pipeline_runs.csv": RUNS.splitlines()[0] + "\n" + RUNS.splitlines()[1] + "\n"
        "z,slice,2026-10,success,u,u,9,1,1,0,\\N,\\N,\\N,\\N,\\N,,{}\n",
        "benchmark_results.csv": "bench_id,stage,measured_at\nbm4,bronze,t2\nbm4,slice,t2\n",
        "dq_results.csv": "check_id,month,checked_at\nDQ-03,2017-01,t1\nDQ-03,2017-01,t2\n",
        "warehouse_months.csv": "month,games\n2017-01,10680708\n2026-10,1300000\n",
    }
    report = export(fake_stack(stack, samples="month\n2026-10\n"), out, logs)
    recon = Table((out / "reconciliation.csv").read_text()).rows
    by = {(r["month"], r["stage"]): r for _, r in recon}
    # 2017-01: the stack's complete run replaces the month (its old clickhouse row goes too)
    assert by[("2017-01", "source")]["checked_at"] == "2026-12-02 11:00:00.000"
    assert ("2017-01", "clickhouse") not in by
    # 2026-10: the sample does not replace the full month
    assert by[("2026-10", "source")]["actual"] == "95395628"
    assert report["samples"] == "not taken as results: ['2026-10']"
    assert report["months"] == "taken from the stack: ['2017-01']"
    assert report["pipeline_runs.csv"] == "6 rows (1 from the stack)"
    assert report["benchmark_results.csv"] == "3 rows (2 from the stack)"
    assert report["dq_results.csv"] == "2 rows (1 from the stack)"
    wh = (out / "warehouse_months.csv").read_text()
    assert wh == 'month,games\n"",1069\n2017-01,10680708\n'  # live row kept, sample not taken
    assert json.loads((out / "summary.json").read_text())["games_reconciled"] == (
        10_680_708 + 95_395_628
    )


def test_force_writes_the_stack_as_it_is(tmp_path: Path) -> None:
    out = tmp_path / "results"
    out.mkdir()
    (out / "benchmark_results.csv").write_text("bench_id\nold\n")
    answers = {name: "month\n" for name in EXPORTS}
    report = export(fake_stack(answers), out, tmp_path, force=True)
    assert (out / "benchmark_results.csv").read_text() == "month\n"
    assert report["benchmark_results.csv"] == "0 rows (forced from the stack)"
