"""BM-4: Spark throughput vs cores per worker (PRD 8.5), on a real sample of a recent month.

For each core count: restart the two Spark workers with that many cores (one executor per
worker, same executor memory), process the same sample from scratch (the first SLICE_CHUNKS
chunks of MONTH, one slice), and read the stage timings the jobs record in ops.pipeline_runs.
Rows go to ops.benchmark_results (experiment BM-4, variant cores=N); a table is printed.
The workers are restarted with the .env core count at the end, whatever happened.

    make bench-cores [CORES="2 3 4"] [M=2026-10] [SLICE_CHUNKS=10] [LABEL=<variant suffix>]
"""

import argparse
import json
import os
import subprocess
import uuid
from datetime import UTC, datetime
from typing import Any

from benchmarks.bm1 import git_sha, spark_default
from ops.clickhouse import ClickHouseHTTP
from ops.months import validate_month

STAGES = ("bronze", "silver", "annotations")
WORKERS = ("spark-worker-1", "spark-worker-2")


def restart_workers(cores: int) -> None:
    env = {**os.environ, "SPARK_WORKER_CORES": str(cores)}
    cmd = ["docker", "compose", "--profile", "lake", "--profile", "spark", "up", "-d", "--wait"]
    subprocess.run([*cmd, "--force-recreate", *WORKERS], env=env, check=True)


def runs_since(ch: ClickHouseHTTP, month: str, since: datetime) -> dict[str, dict[str, Any]]:
    sql = (
        "SELECT job, status, duration_s, rows_in, rows_out, spill_bytes, details "
        f"FROM ops.pipeline_runs WHERE month = '{validate_month(month)}' "
        f"AND started_at >= parseDateTime64BestEffort('{since.isoformat()}', 3, 'UTC') "
        "ORDER BY started_at FORMAT JSONEachRow"
    )
    rows = [json.loads(line) for line in ch.query(sql).splitlines() if line]
    return {r["job"]: r for r in rows}  # latest run per job wins


def rows_for(
    runs: dict[str, dict[str, Any]],
    month: str,
    cores: int,
    bench_id: str,
    cfg: dict[str, Any],
    label: str = "",
) -> list[dict[str, Any]]:
    """Benchmark rows for one core count: one per stage, plus 'slice' (their sum)."""
    missing = [s for s in (*STAGES, "slice") if runs.get(s, {}).get("status") != "success"]
    if missing:
        raise SystemExit(f"cores={cores}: no successful run recorded for {missing}")
    games = int(runs["bronze"]["rows_in"])
    raw = int(json.loads(runs["slice"]["details"])["uncompressed_bytes_total"])
    now = datetime.now(UTC).isoformat()
    secs = {s: float(runs[s]["duration_s"]) for s in STAGES}
    secs["slice"] = sum(secs.values())
    spill = sum(int(runs[s]["spill_bytes"] or 0) for s in STAGES)
    config = json.dumps({**cfg, "worker_cores": cores, "spill_bytes": spill})
    return [
        {
            "bench_id": bench_id,
            "experiment": "BM-4",
            "variant": f"cores={cores}" + (f" {label}" if label else ""),
            "month": month,
            "stage": stage,
            "games": games,
            "raw_bytes": raw,
            "seconds": round(s, 2),
            "games_per_s": round(games / s, 1),
            "raw_mib_per_s": round(raw / 2**20 / s, 2),
            "peak_disk_ratio": None,
            "config": config,
            "measured_at": now,
        }
        for stage, s in secs.items()
    ]


def table(results: list[dict[str, Any]]) -> str:
    lines = ["cores  bronze_s  silver_s  annot_s  slice_s  games/s  MiB/s  spill_MiB  speedup"]
    by_variant: dict[str, dict[str, dict[str, Any]]] = {}
    for r in results:
        by_variant.setdefault(r["variant"], {})[r["stage"]] = r
    base = None
    for variant, st in by_variant.items():
        s = st["slice"]
        base = base or s["seconds"]
        spill = json.loads(s["config"])["spill_bytes"] / 2**20
        lines.append(
            f"{variant.removeprefix('cores=').split()[0]:>5}  {st['bronze']['seconds']:>8.0f}  "
            f"{st['silver']['seconds']:>8.0f}  {st['annotations']['seconds']:>7.0f}  "
            f"{s['seconds']:>7.0f}  {s['games_per_s']:>7.0f}  {s['raw_mib_per_s']:>5.1f}  "
            f"{spill:>9.0f}  {base / s['seconds']:>6.2f}x"
        )
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--cores", type=int, nargs="+", default=[2, 3, 4])
    parser.add_argument("--month", default="2026-10")
    parser.add_argument("--slice-chunks", type=int, default=10)
    parser.add_argument("--label", default="", help="variant suffix, e.g. a config change")
    args = parser.parse_args()
    month = validate_month(args.month)

    ch = ClickHouseHTTP.from_env()
    bench_id = str(uuid.uuid4())
    cfg = {
        "workers": len(WORKERS),
        "executor_memory": spark_default("spark.executor.memory"),
        "sample_chunks": args.slice_chunks,
        "git_sha": git_sha(),
    }
    results: list[dict[str, Any]] = []
    default_cores = int(os.environ.get("SPARK_WORKER_CORES", "3"))
    try:
        for cores in args.cores:
            print(f"BM-4 cores={cores}: restarting workers, processing the sample", flush=True)
            restart_workers(cores)
            since = datetime.now(UTC)
            env = {**os.environ, "SPARK_CONF": f"--conf spark.executor.cores={cores}"}
            cmd = ["make", "month-sliced", f"M={month}", "FRESH=1", "MAX_SLICES=1",
                   f"SLICE_CHUNKS={args.slice_chunks}"]  # fmt: skip
            subprocess.run(cmd, env=env, check=True)
            runs = runs_since(ch, month, since)
            rows = rows_for(runs, month, cores, bench_id, cfg, args.label)
            ch.insert("ops.benchmark_results", rows)
            results.extend(rows)
            print(table(results), flush=True)
    finally:
        print(f"BM-4 restoring workers to {default_cores} cores", flush=True)
        restart_workers(default_cores)
    label = f" label={args.label}" if args.label else ""
    print(f"BM-4 bench_id={bench_id} month={month} sample={args.slice_chunks} chunks{label}")
    print(table(results))


if __name__ == "__main__":
    main()
