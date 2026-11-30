MODEL (
  name marts.retention_cohorts,
  kind FULL,
  grain (cohort_month, months_since),
  description 'Monthly retention (FR-BI1): players grouped by the UTC month of their first game; share active (any session) N months later.',
  audits (
    not_null(columns := (cohort_month, months_since, cohort_size, active_players, retention)),
    unique_combination_of_columns(columns := (cohort_month, months_since)),
    accepted_range(column := retention, min_v := 0, max_v := 1),
    assert_month0_full
  )
);

WITH cohorts AS (
  SELECT player, toStartOfMonth(toDate(first_seen)) AS cohort_month
  FROM core.dim_players
), sizes AS (
  SELECT cohort_month, COUNT(*) AS cohort_size
  FROM cohorts
  GROUP BY cohort_month
), player_months AS (
  SELECT DISTINCT player, toStartOfMonth(toDate(session_start)) AS activity_month
  FROM marts.sessions
)
SELECT
  c.cohort_month AS cohort_month,
  toRelativeMonthNum(pm.activity_month) - toRelativeMonthNum(c.cohort_month) AS months_since,
  s.cohort_size AS cohort_size,
  COUNT(*) AS active_players,
  COUNT(*) / s.cohort_size AS retention
FROM player_months AS pm
JOIN cohorts AS c ON pm.player = c.player
JOIN sizes AS s ON c.cohort_month = s.cohort_month
GROUP BY c.cohort_month, months_since, s.cohort_size
