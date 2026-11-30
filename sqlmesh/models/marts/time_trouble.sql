MODEL (
  name marts.time_trouble,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column month,
    batch_size 1
  ),
  cron '@monthly',
  grain (month, speed, rating_band),
  description 'Time pressure per UTC month, speed and rating band (PRD marts.time_trouble). time_forfeit_rate from terminations (every year); trouble_rate = share of games with clocks where a side fell below max(10% of base, 5 s) (clocks exist from 2017-04, NULL before). Correspondence excluded.',
  audits (
    not_null(columns := (month, speed, rating_band, games, time_forfeit_rate, games_with_clock)),
    unique_combination_of_columns(columns := (month, speed, rating_band)),
    accepted_range(column := time_forfeit_rate, min_v := 0, max_v := 1),
    accepted_range(column := trouble_rate, min_v := 0, max_v := 1)
  )
);

WITH games AS (
  SELECT
    game_id,
    toStartOfMonth(toDate(played_at)) AS month,
    speed,
    @rating_band(intDiv(white_elo + black_elo, 2)) AS rating_band,
    termination
  FROM core.games
  WHERE played_at BETWEEN @start_dt AND @end_dt AND speed != 'correspondence'
), clocks AS (
  SELECT
    game_id,
    1 AS has_clock_row,
    time_trouble_white OR time_trouble_black AS in_trouble
  FROM core.game_time_stats
  WHERE game_id IN (SELECT game_id FROM games)
), joined AS (
  SELECT
    g.month AS month,
    g.speed AS speed,
    g.rating_band AS rating_band,
    g.termination AS termination,
    c.has_clock_row AS has_clock_row,
    c.in_trouble AS in_trouble
  FROM games AS g
  LEFT JOIN clocks AS c ON g.game_id = c.game_id
)
SELECT
  month,
  speed,
  rating_band,
  COUNT(*) AS games,
  countIf(termination = 'Time forfeit') / COUNT(*) AS time_forfeit_rate,
  countIf(has_clock_row = 1) AS games_with_clock,
  if(
    countIf(has_clock_row = 1) > 0,
    countIf(has_clock_row = 1 AND in_trouble) / countIf(has_clock_row = 1),
    NULL
  ) AS trouble_rate
FROM joined
GROUP BY month, speed, rating_band
