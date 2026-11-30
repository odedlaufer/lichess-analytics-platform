-- Per-game clock and eval stats from silver (FR-SP4). Idempotent; applied by `make ch-ddl`.
-- Keyed by game_id per dump month: reloading a month collapses into the same rows.
CREATE TABLE IF NOT EXISTS core.fct_game_time_stats
(
    game_id                String,
    month                  LowCardinality(String),
    white_final_clock_s    Nullable(Float64),
    black_final_clock_s    Nullable(Float64),
    white_avg_move_time_s  Nullable(Float64),
    black_avg_move_time_s  Nullable(Float64),
    white_time_added_s     Float64,
    black_time_added_s     Float64,
    time_trouble_white     Bool,
    time_trouble_black     Bool,
    clock_count            UInt16,
    loaded_at              DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(loaded_at)
PARTITION BY month
ORDER BY game_id;

CREATE TABLE IF NOT EXISTS core.fct_game_eval_stats
(
    game_id               String,
    month                 LowCardinality(String),
    blunders_white        UInt16,
    blunders_black        UInt16,
    max_eval_swing_pawns  Float64,
    eval_count            UInt16,
    loaded_at             DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(loaded_at)
PARTITION BY month
ORDER BY game_id;
