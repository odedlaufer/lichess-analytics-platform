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

## Marts (Phase 3.3)
- Incremental by time (FR-SM1), **one month per batch**: exact distinct counts over all
  135M games at once do not fit ClickHouse's 3 GB; a month does.
- `marts.player_daily_activity`: per UTC day and speed, `uniqExactArray([white, black])` active
  players and games.
- `marts.sessions`: a gap > 30 min between game starts begins a new session, computed with
  `arrayDifference` + `arrayCumSum` per player (no 270M-row window sort). A session crossing a
  month boundary is split (built per month).
- Model `start` is **2012-12-01**: Lichess's 2013-01 file begins 2012-12-31 23:00 UTC (ADR-008);
  starting at 2013-01-01 silently dropped those 135 games from both marts.
- Verified: daily games = 134,891,086 and session player-games = 269,782,172 (= 2 × games).
- `marts.retention_cohorts` (FULL; ~1.3k cells): cohort = UTC month of the first game
  (`dim_players.first_seen`), activity = months with a session (`marts.sessions`, 63M rows instead
  of 270M player-games). Custom audit `assert_month0_full`: month 0 must hold the whole cohort,
  which catches any disagreement between the two sources. Verified: cohort sizes sum to all
  1,091,660 players; 2014–2015 cohorts average 27.9% at month 1 and 9.2% at month 12.
- Explicit types on `dim_players` aggregates (`maxIf`, `argMaxIf`): SQLMesh cannot infer them,
  and tests of downstream models need them to build mock inputs.
- Shared rules as SQLMesh macros (`sqlmesh/macros/ratings.py`): `@rating_band(elo)` = 200-point
  bands open at both ends (`0-999` … `2400+`, labels that sort correctly as text, `unknown` if NULL), applied to the average of both
  ratings; `@rating_gap_bucket(white, black)` = White minus Black in 100-point buckets labelled by
  the lower edge, clamped to -500..400. Unit-tested through `rating_band_outcomes` (boundaries,
  both upset directions, exclusions).
- `marts.opening_trends_monthly`: share within (month, speed, band) and `white_score` (draw = ½,
  games with a result only). Verified: 134,891,086 games; shares sum to exactly 1; White scores
  51.64% overall.
- `marts.rating_band_outcomes`: games with both ratings and a result only; upset rate falls with
  the gap (|gap| 0–99: 42.8% … 400+: ~10–13%).
- `marts.time_trouble`: per month × speed × band, time-forfeit rate (terminations, every year) and
  low-clock rate (clock stats, from 2017-04; NULL before); correspondence excluded. Stats tables
  are read through FINAL views (`core.game_time_stats`, `core.game_eval_stats`). Verified: covers
  all 134,361,049 non-correspondence games; time-forfeit rate falls from 80% (ultrabullet) to 15%
  (classical). "Time forfeit" is Lichess's termination label, an upper bound on flag decisions.

## Dashboards (Phase 3.5)
- Built from code (`bi/dashboards.py`, `make dashboards`) through Superset's REST API: datasets,
  charts and dashboards matched by name and updated; charts tagged "Managed by bi/dashboards.py"
  and pruned when no longer defined (hand-made charts are never touched). Chart parameters follow
  Superset 6.1's own example dashboards; charts carry no query_context.
- Three dashboards on the marts only: engagement, openings, ratings and outcomes. Two marts added
  for them: `session_stats_monthly`, `termination_mix`.
- Time series stop at 2016-12 (the continuous backfill; 2017-01..03 are not loaded); bar charts use
  all loaded data. Retention heatmap: 2013–2016 cohorts, months 1–12, cohorts labelled YYYY-MM.
- Rating band labels sort as text (`0-999` … `2400+`), so charts order them without extra columns.
