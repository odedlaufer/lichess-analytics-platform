MODEL (
  name marts.termination_mix,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column month,
    batch_size 1
  ),
  cron '@monthly',
  grain (month, speed, termination),
  description 'How games end per UTC month and speed (FR-BI3): Normal, Time forfeit, Abandoned, Rules infraction, Unterminated.',
  audits (
    not_null(columns := (month, speed, termination, games)),
    unique_combination_of_columns(columns := (month, speed, termination)),
    accepted_range(column := games, min_v := 1)
  )
);

SELECT
  toStartOfMonth(toDate(played_at)) AS month,
  speed,
  termination,
  COUNT(*) AS games
FROM core.games
WHERE played_at BETWEEN @start_dt AND @end_dt
GROUP BY month, speed, termination
