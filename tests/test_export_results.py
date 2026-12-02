import json
from pathlib import Path

from tools.export_results import EXPORTS, export, rows_in, summarize, write_if_not_smaller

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


def test_never_shrinks_a_committed_table(tmp_path: Path) -> None:
    p = tmp_path / "t.csv"
    assert write_if_not_smaller(p, "a\n1\n2\n", force=False) == "2 rows"
    assert write_if_not_smaller(p, "a\n", force=False).startswith("kept (2 rows")
    assert rows_in(p.read_text()) == 2
    assert write_if_not_smaller(p, "a\n1\n2\n3\n", force=False) == "3 rows"
    assert write_if_not_smaller(p, "a\n", force=True) == "0 rows"


def test_export_writes_every_table_copies_measures_and_summarizes(tmp_path: Path) -> None:
    answers = {
        "reconciliation.csv": RECON,
        "pipeline_runs.csv": RUNS,
        "benchmark_results.csv": "bench_id\n",
        "dq_results.csv": "run_id\n",
        "warehouse_months.csv": WAREHOUSE,
    }
    sql_to_name = {sql + " FORMAT CSVWithNames": name for name, sql in EXPORTS.items()}
    logs = tmp_path / "logs"
    logs.mkdir()
    (logs / "measure-2026-10.json").write_text('{"month": "2026-10"}')
    out = tmp_path / "results"
    report = export(lambda sql: answers[sql_to_name[sql]], out, logs)
    assert sorted(p.name for p in out.iterdir()) == sorted([*EXPORTS, "measure", "summary.json"])
    assert (out / "measure" / "2026-10.json").read_text() == '{"month": "2026-10"}\n'
    assert json.loads((out / "summary.json").read_text())["months_reconciled"] == 2
    assert report["summary.json"] == "2 months, 106,076,336 games"
    # an empty stack later (after destroy) keeps the committed results
    empty = {name: text.splitlines()[0] + "\n" for name, text in answers.items()}
    again = export(lambda sql: empty[sql_to_name[sql]], out, logs)
    assert again["reconciliation.csv"].startswith("kept (8 rows")
    assert json.loads((out / "summary.json").read_text())["months_reconciled"] == 2
