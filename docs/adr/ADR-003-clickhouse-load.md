# ADR-003: ClickHouse load method (PRD Q2)

- Status: Accepted (Phase 3.1)
- Date: 2026-11-29

## Question
Load ClickHouse from exported gold Parquet with `s3()`, or read Delta directly with `deltaLake()`?

## Evidence
- Phase 0 gate: both methods read a single-version table correctly.
- Real silver (zstd, partitioned by month, Z-ordered, older versions kept 7 days):
  - `deltaLake()` counts exact: 2016-01 = 4,770,357; all months = 134,891,086.
  - A plain `s3()` glob over silver's folder would also read older file versions and
    count games two or more times; it is only safe on an exported single-version snapshot.
  - Load of 2016-01 into `core.fct_games` via `deltaLake()`: 6.2 s (~750k rows/s).
  - Timestamps exact (game `00hMUMwf` 2015-12-31 23:34:36 in silver, `deltaLake()` and the fact).

## Decision
`deltaLake()` over silver; no gold export (FR-SP7 not needed): the current snapshot, no extra
job, no extra copy on disk. Credentials come from the `lake_s3` named collection.

## Consequences
- Every column arrives Nullable (Delta schema); the loader casts to strict types, declaring
  non-null exactly what the silver contract guarantees.
- The `deltaLake()` user needs `show_named_collections_secrets` (ADR-006 user config).

## Addendum (Phase 3.4): clock and eval stats
`core.fct_game_time_stats` and `core.fct_game_eval_stats` (DDL 005, ReplacingMergeTree keyed by
game_id per dump month) load with the same `deltaLake()` loader. Each table reconciles on its own
stage (`clickhouse`, `clickhouse_time_stats`, `clickhouse_eval_stats`); the loader skips a table
whose month already reconciled (`FORCE=1` reloads). Verified: time stats 11,273,096, eval stats
17,683,251, both equal to silver.
