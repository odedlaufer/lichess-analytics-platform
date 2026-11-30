-- Every player is active in the month of their first game, so month 0 must hold the whole
-- cohort. A mismatch means cohorts and activity disagree about who played when.
AUDIT (
  name assert_month0_full
);

SELECT *
FROM @this_model
WHERE months_since = 0 AND active_players != cohort_size
