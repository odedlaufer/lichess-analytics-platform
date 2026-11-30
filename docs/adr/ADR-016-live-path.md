# ADR-016: Live path design from Lichess's official API spec

- Status: Accepted
- Date: 2026-11-30

## Evidence (PRD Q1 and the PRD's assumptions)
From the official OpenAPI spec (`lichess-org/api`, `doc/specs`) and three real requests:

| Endpoint | PRD assumed | Spec / observed |
| --- | --- | --- |
| `POST /api/stream/games-by-users` | all games of tracked players | at most 300 users; **only games where both players are in the list**; events carry no type: `statusName` = `started` for a start, a finish status otherwise; starts carry `createdAt` |
| `GET /api/player/top/{nb}/{perfType}` | top 200 per speed | **at most 100** (observed: 100 rows) |
| `GET /api/users/status` | all tracked players per poll | **at most 100 ids**; `withGameIds` adds `playingId`; observed: 101 ids → HTTP 200 with **100 rows** (the extra id silently dropped) |
| `POST /api/games/export/_ids` | 300 ids | up to 300; ongoing games delayed by 3 moves |

## Decisions
- Tracked players: top **100** per speed (bullet, blitz, rapid, classical), refreshed daily
  (`make live-tracked`), published to `lichess.tracked_players` and kept in `data/live/tracked.json`.
- Coverage of every tracked player's games comes from the **status poller** (every 5 s, batches of
  ≤ 100, `withGameIds`): a `playingId` appearing = started, disappearing = finished. It checks rows
  returned = ids sent; a mismatch goes to the DLQ.
- `games-by-users` (top 300) is the real-time path for games between tracked players and the
  source of Lichess event times (`createdAt`) for the latency SLO.
- The enricher fetches finished games only (export delays ongoing games), ≤ 300 ids per request.
- Fair use (FR-LV6): one shared client; short requests strictly one at a time; a 429 pauses every
  caller for 60 s; streams take the lock only to connect, one connection per stream type,
  reconnecting with capped exponential backoff (1, 2, 4 … 60 s).
- Messages validated with pydantic (FR-LV7); invalid ones and sanity-check failures go to
  `dlq.lichess` with the reason. Kafka producer idempotent, `acks=all`, keyed by game or user id
  (FR-LV8).

## ClickHouse ingestion (Phase 4.3)
- One Kafka engine table per topic, each with its own consumer group, reading every message as one
  raw JSON string (`JSONAsString`); materialized views parse it into typed `live.*` tables (90-day
  TTL) and `ops.collector_metrics`. A changed message shape yields NULLs, not a stuck consumer.
- `kafka_flush_interval_ms = 1000` (default 7.5 s, which alone would break the 5 s latency SLO).
- `live.game_events` is a ReplacingMergeTree on (game, event, source): a repeated event collapses (DQ-11).
- Finished rated standard games flow `live.game_details` → `core.fct_games` as version 1, source
  `live` (FR-CH3). Termination labels follow Lichess's own PGN code (lila `PgnDump.scala`:
  timeout and outoftime → Time forfeit, aborted and noStart → Abandoned, …); the enricher requests
  `moves=true` so the ply count is real. The monthly dump (version 2) replaces every live row.

## Phase 4 gate (2026-11-30, 6-hour capture)
- Run: 359 min, 373 tracked players; 1,452,009 status messages, 152 games-by-users events,
  1,183 finished games enriched, 19,238 TV events; 0 dead letters, 0 reconnects, 0 undelivered.
- `make live-gate HOURS=6`: uptime 100.00% (324 min in the window); end-to-end latency
  (createdAt -> ClickHouse) n=69, p50 0.55 s, **p95 1.27 s**, max 1.48 s; pipeline latency
  n=1,302,889, p50 0.71 s, **p95 1.63 s**; replay test passed (1,000/1,000 replaced, 0 duplicates).
