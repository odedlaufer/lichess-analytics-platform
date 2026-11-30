MODEL (
  name core.game_eval_stats,
  kind VIEW,
  grain game_id,
  description 'Deduplicated per-game engine-eval stats (core.fct_game_eval_stats FINAL).'
);

SELECT *
FROM core.fct_game_eval_stats FINAL
