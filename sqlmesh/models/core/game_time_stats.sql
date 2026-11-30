MODEL (
  name core.game_time_stats,
  kind VIEW,
  grain game_id,
  description 'Deduplicated per-game clock stats (core.fct_game_time_stats FINAL).'
);

SELECT *
FROM core.fct_game_time_stats FINAL
