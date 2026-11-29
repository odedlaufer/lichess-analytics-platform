MODEL (
  name core.dim_players,
  kind FULL,
  grain player,
  description 'One row per player: first/last game, games played, peak rating per speed, latest title.',
  audits (
    not_null(columns := (player, first_seen, last_seen, games)),
    unique_values(columns := (player))
  )
);

WITH sides AS (
  SELECT white AS player, played_at, speed, white_elo AS elo, white_title AS title
  FROM core.games
  UNION ALL
  SELECT black AS player, played_at, speed, black_elo AS elo, black_title AS title
  FROM core.games
)
SELECT
  player,
  MIN(played_at) AS first_seen,
  MAX(played_at) AS last_seen,
  COUNT(*) AS games,
  maxIf(elo, speed = 'ultrabullet') AS peak_ultrabullet,
  maxIf(elo, speed = 'bullet') AS peak_bullet,
  maxIf(elo, speed = 'blitz') AS peak_blitz,
  maxIf(elo, speed = 'rapid') AS peak_rapid,
  maxIf(elo, speed = 'classical') AS peak_classical,
  maxIf(elo, speed = 'correspondence') AS peak_correspondence,
  argMaxIf(title, played_at, title IS NOT NULL) AS title
FROM sides
GROUP BY player
