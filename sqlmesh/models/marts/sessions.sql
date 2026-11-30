MODEL (
  name marts.sessions,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column session_start,
    batch_size 1
  ),
  cron '@monthly',
  grain (player, session_start),
  description 'Play sessions per player: a gap of more than 30 minutes between game starts begins a new session (FR-BI1). Built per month; a session crossing a month boundary is split.',
  audits (
    not_null(columns := (player, session_start, session_end, games)),
    unique_combination_of_columns(columns := (player, session_start)),
    accepted_range(column := games, min_v := 1)
  )
);

WITH sides AS (
  SELECT white AS player, played_at FROM core.games WHERE played_at BETWEEN @start_dt AND @end_dt
  UNION ALL
  SELECT black AS player, played_at FROM core.games WHERE played_at BETWEEN @start_dt AND @end_dt
), per_player AS (
  SELECT
    player,
    arraySort(groupArray(played_at)) AS starts
  FROM sides
  GROUP BY player
), numbered AS (
  SELECT
    player,
    starts,
    arrayCumSum(
      arrayMap(gap -> toUInt32(gap > 1800), arrayDifference(arrayMap(t -> toUnixTimestamp(t), starts)))
    ) AS session_no
  FROM per_player
)
SELECT
  player,
  MIN(start) AS session_start,
  MAX(start) AS session_end,
  COUNT(*) AS games,
  toUnixTimestamp(MAX(start)) - toUnixTimestamp(MIN(start)) AS span_s
FROM numbered
ARRAY JOIN starts AS start, session_no AS session
GROUP BY player, session
