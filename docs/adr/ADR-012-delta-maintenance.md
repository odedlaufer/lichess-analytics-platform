# ADR-012: Delta maintenance per month (FR-SP6)

- Status: Accepted
- Date: 2026-11-29

## Decisions
- `make maintenance M=` (last step of `make month`), with preflight, heartbeat and watchdog.
- **silver.games**: `OPTIMIZE … ZORDER BY (played_at, eco)` so filters on date and opening skip
  files. Z-ORDER rewrites every file of the month, so it is skipped when the table history
  shows nothing changed the month since its last Z-ORDER (writes scoped to other months and
  VACUUM are ignored; an unscoped append invalidates). Reruns are cheap and idempotent.
- **Other month-partitioned tables** (annotation stats, quarantine): bin-packing
  `OPTIMIZE` only when the month has more than one file averaging under 128 MiB. bronze is
  never compacted (ADR-013).
- **VACUUM** every table with 168 h retention (Delta's default minimum): time travel older
  than 7 days is given up to reclaim files left by reruns.
- Measured per run (stored in `ops.pipeline_runs.details`): files and MiB per table and month
  before/after, OPTIMIZE's files added/removed, and a selective silver query (one day, one
  ECO code) timed before/after (median of 3).
