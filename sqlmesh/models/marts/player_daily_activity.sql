MODEL (
  name marts.player_daily_activity,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column day,
    batch_size 31
  ),
  cron '@daily',
  grain (day, speed),
  description 'Active players and games per UTC day and speed (FR-BI1). One month per batch keeps exact distinct counts within ClickHouse memory.',
  audits (
    not_null(columns := (day, speed, active_players, games)),
    unique_combination_of_columns(columns := (day, speed)),
    accepted_range(column := active_players, min_v := 1)
  )
);

SELECT
  toDate(played_at) AS day,
  speed,
  uniqExactArray([white, black]) AS active_players,
  COUNT(*) AS games
FROM core.games
WHERE played_at BETWEEN @start_dt AND @end_dt
GROUP BY day, speed
