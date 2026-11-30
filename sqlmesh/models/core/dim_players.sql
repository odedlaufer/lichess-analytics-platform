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
  CAST(maxIf(elo, speed = 'ultrabullet') AS Nullable(UInt16)) AS peak_ultrabullet,
  CAST(maxIf(elo, speed = 'bullet') AS Nullable(UInt16)) AS peak_bullet,
  CAST(maxIf(elo, speed = 'blitz') AS Nullable(UInt16)) AS peak_blitz,
  CAST(maxIf(elo, speed = 'rapid') AS Nullable(UInt16)) AS peak_rapid,
  CAST(maxIf(elo, speed = 'classical') AS Nullable(UInt16)) AS peak_classical,
  CAST(maxIf(elo, speed = 'correspondence') AS Nullable(UInt16)) AS peak_correspondence,
  CAST(argMaxIf(title, played_at, title IS NOT NULL) AS Nullable(String)) AS title
FROM sides
GROUP BY player
