# ADR-015: SQLMesh on ClickHouse

- Status: Accepted
- Date: 2026-11-29

## Decisions
- **SQLMesh 0.236.4** (`sqlmesh[clickhouse]`); state in Postgres (`sqlmesh_state`, FR-SM5) via
  `psycopg2-binary` (the `postgres` extra needs a source build of psycopg2 on macOS).
- **External model** `core.fct_games` (`external_models.yaml`): SQLMesh tracks its columns and
  lineage but never builds or replaces it (verified: still the only `fct_games`,
  ReplacingMergeTree, 134,891,086 games after plans).
- **One deduplication point:** `core.games` is a VIEW over `core.fct_games FINAL` (dump rows
  replace live rows, ADR-004). Every model reads `core.games`, never the fact table, so no model
  can forget `FINAL`.
- **Virtual environments (FR-SM4):** `make sqlmesh-dev` builds in `core__dev`; `make sqlmesh-prod`
  promotes by switching views (verified: "No physical layer updates", "No model batches").
- **Unit tests on ClickHouse** (`test_connection`), because models use ClickHouse functions
  (maxIf, argMaxIf); tests mock `core.games`, so they need no `FINAL`.
- **Audits on every model** (FR-SM3); a failing audit stops the plan.

## First model
`core.dim_players`: 1,091,660 players, 269,782,172 player-games (= 2 × games), built in ~20 s.
