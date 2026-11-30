MODEL (
  name marts.session_stats_monthly,
  kind INCREMENTAL_BY_TIME_RANGE (
    time_column month,
    batch_size 1
  ),
  cron '@monthly',
  grain month,
  description 'Session summary per UTC month for dashboards (FR-BI1): sessions, players, games per session, session span.',
  audits (
    not_null(columns := (month, sessions, players, session_games, games_per_session, median_span_min)),
    unique_values(columns := (month)),
    accepted_range(column := games_per_session, min_v := 1)
  )
);

SELECT
  toStartOfMonth(toDate(session_start)) AS month,
  COUNT(*) AS sessions,
  uniqExact(player) AS players,
  SUM(games) AS session_games,
  SUM(games) / COUNT(*) AS games_per_session,
  COUNT(*) / uniqExact(player) AS sessions_per_player,
  quantileExact(0.5)(span_s) / 60 AS median_span_min
FROM marts.sessions
WHERE session_start BETWEEN @start_dt AND @end_dt
GROUP BY month
