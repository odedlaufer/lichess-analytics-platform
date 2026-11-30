MODEL (
  name marts.opening_trends_monthly,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column month,
    batch_size 1
  ),
  cron '@monthly',
  grain (month, speed, rating_band, opening_family),
  description 'Opening popularity and score per UTC month, speed and rating band (FR-BI2). Band = average of both ratings; share = games of the opening / all games of the month, speed and band; white_score counts a draw as half and only games with a result.',
  audits (
    not_null(columns := (month, speed, rating_band, opening_family, games, share)),
    unique_combination_of_columns(columns := (month, speed, rating_band, opening_family)),
    accepted_range(column := share, min_v := 0, max_v := 1),
    accepted_range(column := white_score, min_v := 0, max_v := 1)
  )
);

WITH games AS (
  SELECT
    toStartOfMonth(toDate(played_at)) AS month,
    speed,
    @rating_band(intDiv(white_elo + black_elo, 2)) AS rating_band,
    opening_family,
    result
  FROM core.games
  WHERE played_at BETWEEN @start_dt AND @end_dt
), agg AS (
  SELECT
    month,
    speed,
    rating_band,
    opening_family,
    COUNT(*) AS games,
    countIf(result = '1-0') AS white_wins,
    countIf(result = '1/2-1/2') AS draws,
    countIf(result = '0-1') AS black_wins
  FROM games
  GROUP BY month, speed, rating_band, opening_family
)
SELECT
  month,
  speed,
  rating_band,
  opening_family,
  games,
  white_wins,
  draws,
  black_wins,
  games / SUM(games) OVER (PARTITION BY month, speed, rating_band) AS share,
  if(
    white_wins + draws + black_wins > 0,
    (white_wins + 0.5 * draws) / (white_wins + draws + black_wins),
    NULL
  ) AS white_score
FROM agg
