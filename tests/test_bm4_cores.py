import json
from typing import Any

import pytest

from benchmarks.bm4_cores import rows_for, table


def runs(bronze_s: float, spill: int = 0) -> dict[str, dict[str, Any]]:
    def r(job: str, secs: float, rows_in: int = 1_300_000) -> dict[str, Any]:
        return {"job": job, "status": "success", "duration_s": secs, "rows_in": rows_in,
                "rows_out": rows_in, "spill_bytes": spill, "details": "{}"}  # fmt: skip

    out = {s: r(s, secs) for s, secs in (("bronze", bronze_s), ("silver", 60), ("annotations", 40))}
    out["slice"] = {**r("slice", 300), "details": json.dumps({"uncompressed_bytes_total": 3 << 30})}
    return out


def test_rows_per_stage_and_slice_total() -> None:
    rows = rows_for(runs(100, spill=2 << 20), "2026-10", 3, "b1", {"git_sha": "x"})
    by = {r["stage"]: r for r in rows}
    assert set(by) == {"bronze", "silver", "annotations", "slice"}
    assert by["slice"]["seconds"] == 200
    assert by["slice"]["games_per_s"] == 6500.0
    assert by["slice"]["raw_mib_per_s"] == round(3 * 1024 / 200, 2)
    assert {r["variant"] for r in rows} == {"cores=3"}
    assert json.loads(by["slice"]["config"]) == {
        "git_sha": "x",
        "worker_cores": 3,
        "spill_bytes": 3 * (2 << 20),
    }


def test_a_failed_stage_stops_the_benchmark() -> None:
    r = runs(100)
    r["silver"]["status"] = "failed"
    with pytest.raises(SystemExit, match=r"cores=4: no successful run recorded for \['silver'\]"):
        rows_for(r, "2026-10", 4, "b1", {})


def test_table_shows_speedup_against_the_first_core_count() -> None:
    rows = rows_for(runs(200), "2026-10", 2, "b", {}) + rows_for(runs(50), "2026-10", 4, "b", {})
    lines = table(rows).splitlines()
    assert lines[1].split()[0] == "2"
    assert lines[1].endswith("1.00x")
    assert lines[2].split()[0] == "4"
    assert lines[2].endswith(f"{300 / 150:.2f}x")


def test_a_label_names_the_variant_and_the_table_keeps_the_core_count() -> None:
    rows = rows_for(runs(100), "2026-10", 3, "b", {}, label="no-write-sort")
    assert {r["variant"] for r in rows} == {"cores=3 no-write-sort"}
    assert table(rows).splitlines()[1].split()[0] == "3"
