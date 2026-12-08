# Lichess Analytics Platform

[![ci](https://github.com/odedlaufer/lichess-analytics-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/odedlaufer/lichess-analytics-platform/actions/workflows/ci.yml)

[![A 1.5-minute tour of the running platform: results site, Superset dashboards, Prefect, Spark and a live ClickHouse reconciliation query](docs/media/tour-poster.jpg)](https://odedlaufer.github.io/lichess-analytics-platform/#tour)

*1.5-minute tour of the running platform (click to play).*

Batch and real-time analytics on every public Lichess game, built on a laptop: self-managed
Spark and Delta Lake on S3-compatible storage, Kafka, ClickHouse, SQLMesh, Prefect and Superset.
A recent month is ~95M games and 211 GiB of raw PGN. The platform reconciles every game from
the published file to the warehouse, and leaves nothing on disk when it is not running.

## Results

| | |
| --- | --- |
| Games processed and reconciled | **425,730,277** across 53 months (2013–2016, 2017-01, 2017-04, 2026-09, 2026-10, 2026-11), exact at every layer: Lichess count → lake bronze → silver (+ quarantine) → ClickHouse ([per month](docs/reconciliation.md), [data](docs/results/reconciliation.csv)) |
| Largest month | 2026-10: 95,395,628 games, 211 GiB raw, processed slice by slice in an 11.7 GB Docker VM |
| A full recent month, measured | 2026-09: 89,616,462 games in 3.7 h; peak disk 1.3× the compressed file (target < 1.5×), 0 OOM kills, at least 827 MiB of memory left in the VM ([measure](docs/results/measure/2026-09.json)) |
| Spark per 13M-game slice | 16 min, down from 29: header-only parse 1.58×, 3 cores per worker 1.53×, no sort before partitioned writes (spill 2.7 GiB → 0) ([benchmarks](docs/benchmark.md)) |
| Bronze throughput | ~88 MiB/s of raw PGN on recent months, 2.6× the Phase 1 baseline |
| Dashboards | p95 44 ms per query on 134.9M games (Phase 3) |
| Live path | Lichess → Kafka → ClickHouse, end-to-end p95 1.27 s over a 6-hour capture; live rows replaced by the monthly dump with zero duplicates (Phase 4) |
| Resting footprint | 0 GB after `make destroy`; `make demo` rebuilds everything from a fresh clone in ~15 min |

Results are exported from the platform's own ops tables to [`docs/results/`](docs/results)
(`make export-results`), so they survive the data being deleted. **[Results site](https://odedlaufer.github.io/lichess-analytics-platform/)**:
the same numbers with charts, rebuilt from `docs/results/` on every merge.

## Architecture

```mermaid
flowchart LR
  subgraph Batch
    D[Lichess monthly dump<br/>.pgn.zst] -->|stream, game-aligned chunks| S[slicer]
    S --> R[(raw/ on SeaweedFS S3)]
    R --> B[Spark: bronze]
    B --> SV[silver + quarantine]
    SV --> A[annotations<br/>clocks, evals]
  end
  subgraph Live
    L[Lichess live API] --> K[Kafka] --> CL[ClickHouse live tables]
  end
  A -->|deltaLake table function| CH[(ClickHouse core.fct_games)]
  CL --> CH
  CH --> M[SQLMesh marts] --> SS[Superset]
  P[Prefect] -. orchestrates .-> S & B & CH
  CH -. ops tables .-> X[docs/results]
```

- **Large months, slice by slice** ([ADR-017](docs/adr/ADR-017-sliced-months.md)): the slicer streams the
  month from Lichess into ~13M-game slices; each slice goes through bronze, silver and
  annotations and its raw data is deleted before the next. Markers make every step safe to
  rerun; duplicates across slices are caught at the month level.
- **Reconciliation, not hope:** every stage writes expected vs actual counts to
  `ops.reconciliation`; a month is loaded into ClickHouse only when silver equals what the lake
  reconciled. Rejected rows go to quarantine with the rule that failed.
- **Zero resting footprint** ([ADR-018](docs/adr/ADR-018-zero-footprint.md)): local data is a disposable cache of
  Lichess; results live in the repo.
- **Measured tuning:** `make measure` samples memory and disk every 5 s during a run and reports
  peak per container, OOM kills and the disk ratio; `make bench-cores` compares Spark settings
  on a real sample.
- **Alerts** (FR-PF4): downloads retry with exponential backoff; a flow that still fails posts
  one Slack message (month, reason, link to the Prefect run), titled "Reconciliation broken"
  when a count check failed. Set `SLACK_WEBHOOK_URL` in `.env`; `make alert-test` checks it.

## Run it yourself

Requires Docker (12 GB of memory for the VM), Python 3.12, [uv](https://docs.astral.sh/uv/), ~15 GB of free disk.

```bash
make demo       # ~15 min: builds the stack, processes 2013-01..03 + a sample of 2026-10, dashboards
make open       # dashboards, Prefect, Spark, ClickHouse and the results site in the browser
make stop       # stop it, data kept (make start: run it again)
make destroy    # exports results, removes every container, volume, image and data/ (0 GB left)
```

While it runs, other projects' containers are stopped (it needs the Docker VM's memory);
`make stop` and `make destroy` restart them. `make help` shows these commands; `make help-all`
every target, e.g. `make month M=2016-01` (whole month), `make month-sliced M=2026-11` (large
month), `make measure M=…`, `make bench-cores`, `make test` (unit tests, no services). When
something fails: [runbook](docs/runbook.md).

| Service | URL |
| --- | --- |
| Superset dashboards | http://localhost:28088 |
| Prefect | http://localhost:24200 |
| Spark master / History Server | http://localhost:28080 / http://localhost:28180 |
| ClickHouse SQL | http://localhost:28123/play |

## Stack

Spark 4.1.1 standalone (2 workers) · Delta Lake 4.4.0 · SeaweedFS (S3) · ClickHouse 26.8 LTS ·
Kafka 4.4 (KRaft) · SQLMesh · Prefect 3 · Superset 6.1 · Pandera · Python 3.12 + uv · Docker
Compose · GitHub Actions. Versions and the memory budget: [ADR-002](docs/adr/ADR-002-versions.md);
every decision: [`docs/adr/`](docs/adr).

## Status

Phases 0–5 complete (stack, lake, warehouse and dashboards, live path, scale and tuning: three
recent ~90M-game months, the last one the clean gate run). Phase 6 (hardening and launch) in
progress: CI, runbook, failure alerts, the results site and `make demo` / `make destroy` are
done; the ops dashboard, fault injection and the remaining alert rules are next.

## License

MIT. Lichess data is CC0.
