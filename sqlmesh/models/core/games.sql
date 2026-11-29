MODEL (
  name core.games,
  kind VIEW,
  grain game_id,
  description 'Deduplicated games: core.fct_games FINAL, where monthly-dump rows replace live rows (ADR-004). Every model reads games here, never the fact table directly.'
);

SELECT *
FROM core.fct_games FINAL
