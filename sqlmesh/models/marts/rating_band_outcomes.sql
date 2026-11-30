MODEL (
  name marts.rating_band_outcomes,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column month,
    batch_size 1
  ),
  cron '@monthly',
  grain (month, speed, rating_band, gap_bucket),
  description 'Outcome rates per UTC month, speed, rating band (average of both ratings) and rating gap (White minus Black, 100-point buckets) (FR-BI3). Games with both ratings and a result only. upset_rate = share of decisive games with unequal ratings won by the lower-rated player.',
  audits (
    not_null(columns := (month, speed, rating_band, gap_bucket, games, white_rate, draw_rate, black_rate)),
    unique_combination_of_columns(columns := (month, speed, rating_band, gap_bucket)),
    accepted_range(column := white_rate, min_v := 0, max_v := 1),
    accepted_range(column := draw_rate, min_v := 0, max_v := 1),
    accepted_range(column := black_rate, min_v := 0, max_v := 1),
    accepted_range(column := upset_rate, min_v := 0, max_v := 1)
  )
);

WITH games AS (
  SELECT
    toStartOfMonth(toDate(played_at)) AS month,
    speed,
    @rating_band(intDiv(white_elo + black_elo, 2)) AS rating_band,
    @rating_gap_bucket(white_elo, black_elo) AS gap_bucket,
    result,
    toInt32(white_elo) - toInt32(black_elo) AS gap
  FROM core.games
  WHERE
    played_at BETWEEN @start_dt AND @end_dt
    AND white_elo IS NOT NULL
    AND black_elo IS NOT NULL
    AND result IN ('1-0', '0-1', '1/2-1/2')
)
SELECT
  month,
  speed,
  rating_band,
  gap_bucket,
  COUNT(*) AS games,
  countIf(result = '1-0') / COUNT(*) AS white_rate,
  countIf(result = '1/2-1/2') / COUNT(*) AS draw_rate,
  countIf(result = '0-1') / COUNT(*) AS black_rate,
  if(
    countIf(result != '1/2-1/2' AND gap != 0) > 0,
    countIf((result = '1-0' AND gap < 0) OR (result = '0-1' AND gap > 0))
      / countIf(result != '1/2-1/2' AND gap != 0),
    NULL
  ) AS upset_rate
FROM games
GROUP BY month, speed, rating_band, gap_bucket
