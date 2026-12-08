# Runbook

What to do when something goes wrong, and how to redo work on purpose. Every step is safe to
rerun: stages are idempotent, and the ops tables say what already succeeded.

SQL below runs in the ClickHouse Play UI (http://localhost:28123/play, user and password from
`.env`). Start what you need with `make focus` (or `make up PROFILES="lake spark olap"`).

## First look

| Where | What it tells you |
| --- | --- |
| Slack alert (`SLACK_WEBHOOK_URL`) | Flow, month, the failing lines, a link to the Prefect run |
| Prefect UI, http://localhost:24200 | Which task failed, its full log, retries |
| `data/logs/slice-<month>.log` | The slicer (download and slicing) of a sliced month |
| Spark History Server, http://localhost:28180 (`make history`) | Stages, spill, executor losses |
| `ops.pipeline_runs`, `ops.reconciliation`, `ops.dq_results` | Every run, every count check, every DQ result |

```sql
-- latest run of each job for a month
SELECT job, argMax(status, started_at) AS status, argMax(error, started_at) AS error
FROM ops.pipeline_runs WHERE month = '2026-09' GROUP BY job;

-- count checks for a month: expected vs actual per stage
SELECT stage, expected, actual, quarantined, reconciled
FROM ops.reconciliation FINAL WHERE month = '2026-09' ORDER BY stage;
```

A job that prints nothing for more than a minute is stuck: every job prints a `PROGRESS` line
each minute, and the watchdog stops it after `TIMEOUT_MIN` (90 by default) (ADR-011).

## Reprocess a month

| Case | Command |
| --- | --- |
| A month failed part way | Run the same command again: `make month M=2016-01` or `make month-sliced M=2026-10`. Finished stages and slices (`_done` markers) are skipped. |
| Several months | `make backfill FROM=2013-01 TO=2016-12`: skips complete months, stops at the first failure. |
| A sliced month from scratch | `make month-sliced M=2026-10 FRESH=1`: deletes the month's `raw/` slices and markers first. |
| Redo silver or annotations of a finished month | Bronze is retired once silver reconciles (ADR-014), so start from the download: `make month M=…` for a small month; `FRESH=1` for a sliced one. |
| Reload one month into ClickHouse | `make ch-load M=2016-01 FORCE=1` |

## Reconciliation broken

A month is loaded into ClickHouse only when its counts agree, so a broken check stops the month
before the warehouse sees it. The alert and `ops.reconciliation` name the stage.

| Stage | Means | Do |
| --- | --- | --- |
| `bronze` (DQ-03) | Games parsed ≠ games counted in the raw chunks | Look for a truncated chunk or an interrupted download: rerun the month (a sliced month: `FRESH=1`). |
| `silver` (DQ-05..08) | Silver + quarantine ≠ bronze, or too much quarantined | Check `ops.dq_results` for the failing rule; `quarantine.games` keeps every rejected row with its rule. A new rule failing on a whole month usually means a format change in that month's PGN (`make profile-bronze M=…` before bronze is retired). |
| `clickhouse` (DQ-12) | Rows loaded ≠ silver | `make ch-load M=… FORCE=1`. If it fails again, compare `SELECT count() FROM core.fct_games WHERE month = '…'` with silver. |
| finalize (sliced months) | Slices do not cover the source count, or a game appears in two slices | `make slice-finalize M=…` prints which check failed; rerun the month with `FRESH=1`. |

```sql
SELECT month, layer, check_id, status, details FROM ops.dq_results
WHERE month = '2026-09' AND status IN ('warn', 'fail') ORDER BY checked_at DESC;
```

## Rebuild ClickHouse from the lake

ClickHouse holds nothing that the lake and Lichess cannot rebuild. Silver stays in the lake
after a month is done, so the warehouse can be rebuilt without reprocessing:

```bash
make up PROFILES="lake olap"
make ch-ddl                                     # tables and views (idempotent)
make load-warehouse FROM=2013-01 TO=2016-12     # loads months whose tables are not reconciled
make sqlmesh-prod                               # marts
make dashboards
```

If the lake is gone too (after `make destroy`), the source of truth is Lichess:
`make demo` for the demo set, or `make backfill` / `make month-sliced` for real months.

## Live path

| Symptom | Do |
| --- | --- |
| Rows in `live.dlq` | Each row has the source, the payload and why it was rejected (validation error, API error, short batch). Fix the model or the collector, then restart `make live`. Live games are also in the next monthly dump, which replaces live rows with zero duplicates (FR-CH4, `make replay-test`), so a lost live game is recovered there. |
| No new live rows | Is `make live` running? `ops.collector_metrics` shows messages and dead letters per collector. |
| HTTP 429 from Lichess | A 429 pauses every API call for a full minute, as Lichess asks (`live/lichess.py`); `ops.collector_metrics.rate_limited` counts them. If they keep coming, stop `make live` and check nothing else on this machine is calling the Lichess API. |

```sql
SELECT source, error, count() AS n, max(at) AS last
FROM live.dlq WHERE at > now() - INTERVAL 1 DAY GROUP BY source, error ORDER BY n DESC;
```

## Memory: an executor was killed

Symptoms: `ExecutorLostFailure`, `exit code 137`, or `Out of memory: Killed process … (java)` in
`docker run --rm --privileged --pid=host alpine dmesg | grep -i 'out of memory'`.

1. Make sure nothing else runs: `make focus` stops other projects' containers; `make preflight`
   checks the VM has enough available memory.
2. The Spark History Server is stopped by `make month-sliced` for the duration of the run; leave
   it off.
3. The budget (ADR-002) is 2 workers × 3 cores, executors of 1792m with `MALLOC_ARENA_MAX=2`, in
   an 11.7 GB Docker VM. Do not raise executor memory or cores without `make measure` on a recent
   month.
4. Rerun the same command: Spark retries lost tasks, and the month resumes where it stopped.

## Disk is full or close to it

- `make preflight` refuses to start a Spark job with less than 15 GiB free on the Mac.
- `make lake-compact` makes SeaweedFS reclaim the space of deleted objects now (the sliced flow
  already runs it after each slice).
- Docker Desktop returns freed blocks of its disk image to macOS over a few minutes.
- A sliced month needs up to 1.5 × the published file size at its peak; check before starting
  (the size is in bytes):
  `curl -sI https://database.lichess.org/standard/lichess_db_standard_rated_2026-09.pgn.zst | grep -i content-length`

## End of a session

```bash
make destroy    # exports results to docs/results/, deletes containers, volumes, images, data/,
                # and restarts the other projects' containers that make focus stopped
```

To keep the data for next time instead: `make stop` (restarts the other containers), later
`make start`.

Commit `docs/results/` afterwards: it is the only thing that outlives the session (ADR-018).
