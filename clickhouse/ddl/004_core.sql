-- Unified games fact (FR-CH2, FR-CH3, ADR-004). Idempotent; applied by `make ch-ddl`.
-- Partitioned by play month, not dump month: the live path (Phase 4) inserts the same games,
-- and ReplacingMergeTree only collapses duplicates inside a partition.
CREATE DATABASE IF NOT EXISTS core;

CREATE TABLE IF NOT EXISTS core.fct_games
(
    game_id            String,
    month              LowCardinality(String),           -- dump month ('' for live rows)
    played_at          DateTime64(3, 'UTC'),
    speed              LowCardinality(String),
    base_s             Nullable(UInt32),
    increment_s        Nullable(UInt32),
    white              String,
    black              String,
    white_elo          Nullable(UInt16),
    black_elo          Nullable(UInt16),
    white_rating_diff  Nullable(Int16),
    black_rating_diff  Nullable(Int16),
    white_title        LowCardinality(Nullable(String)),
    black_title        LowCardinality(Nullable(String)),
    result             LowCardinality(String),
    termination        LowCardinality(String),
    tournament_id      Nullable(String),
    eco                LowCardinality(String),
    opening_family     LowCardinality(String),
    opening_variation  LowCardinality(Nullable(String)),
    ply_count          UInt16,
    has_clock          Bool,
    has_eval           Bool,
    source             LowCardinality(String),           -- dump | live
    version            UInt8,                            -- 1 = live, 2 = monthly dump (wins)
    loaded_at          DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(played_at)
ORDER BY (toDate(played_at), game_id);
