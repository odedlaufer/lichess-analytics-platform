-- Live path in ClickHouse (FR-CH1, FR-CH3, OBS-3). Idempotent; applied by `make ch-ddl`.
-- Each topic is read by a Kafka engine table as one raw JSON string per message (JSONAsString),
-- and materialized views parse it with JSONExtract: a changed message shape yields NULLs, never
-- a consumer stuck on a message it cannot parse. Blocks flush every second (default 7.5 s).
-- One consumer group per table: tables sharing a group would rebalance each other.
CREATE DATABASE IF NOT EXISTS live;

-- ---- typed tables ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS live.user_status
(
    user_id      LowCardinality(String),
    online       Bool,
    playing      Bool,
    streaming    Bool,
    playing_id   Nullable(String),
    polled_at    DateTime64(3, 'UTC'),
    ingested_at  DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toDate(polled_at)
ORDER BY (user_id, polled_at)
TTL toDateTime(polled_at) + INTERVAL 90 DAY;

-- DQ-11: one row per (game, event, source); a re-sent event collapses
CREATE TABLE IF NOT EXISTS live.game_events
(
    game_id       String,
    event         LowCardinality(String),
    source        LowCardinality(String),
    event_time    Nullable(DateTime64(3, 'UTC')),
    observed_at   DateTime64(3, 'UTC'),
    speed         LowCardinality(Nullable(String)),
    rated         Nullable(Bool),
    white         Nullable(String),
    black         Nullable(String),
    white_rating  Nullable(UInt16),
    black_rating  Nullable(UInt16),
    status        LowCardinality(Nullable(String)),
    winner        LowCardinality(Nullable(String)),
    ingested_at   DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toDate(observed_at)
ORDER BY (game_id, event, source)
TTL toDateTime(observed_at) + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS live.game_details
(
    game_id            String,
    rated              Bool,
    variant            LowCardinality(String),
    speed              LowCardinality(String),
    created_at         DateTime64(3, 'UTC'),
    last_move_at       DateTime64(3, 'UTC'),
    status             LowCardinality(String),
    white              String,
    black              String,
    white_title        LowCardinality(Nullable(String)),
    black_title        LowCardinality(Nullable(String)),
    white_elo          Nullable(UInt16),
    black_elo          Nullable(UInt16),
    white_rating_diff  Nullable(Int16),
    black_rating_diff  Nullable(Int16),
    winner             LowCardinality(Nullable(String)),
    eco                LowCardinality(String),
    opening_name       String,
    base_s             Nullable(UInt32),
    increment_s        Nullable(UInt32),
    ply_count          UInt16,
    ingested_at        DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toDate(last_move_at)
ORDER BY game_id
TTL toDateTime(last_move_at) + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS live.tv_moves
(
    game_id        String,
    kind           LowCardinality(String),
    fen            String,
    last_move      Nullable(String),
    white_clock_s  Nullable(UInt32),
    black_clock_s  Nullable(UInt32),
    white          Nullable(String),
    black          Nullable(String),
    observed_at    DateTime64(3, 'UTC'),
    ingested_at    DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toDate(observed_at)
ORDER BY (game_id, observed_at)
TTL toDateTime(observed_at) + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS live.tracked_players
(
    tracked_on  Date,
    speed       LowCardinality(String),
    rank        UInt8,
    user_id     String,
    username    String,
    rating      UInt16,
    title       LowCardinality(Nullable(String))
)
ENGINE = ReplacingMergeTree
ORDER BY (tracked_on, speed, rank);

CREATE TABLE IF NOT EXISTS live.dlq
(
    source       LowCardinality(String),
    key          Nullable(String),
    payload      String,
    error        String,
    at           DateTime64(3, 'UTC'),
    ingested_at  DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY at
TTL toDateTime(at) + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS ops.collector_metrics
(
    collector     LowCardinality(String),
    at            DateTime64(3, 'UTC'),
    messages      UInt64,
    dead_letters  UInt64,
    connections   UInt32,
    reconnects    UInt32,
    rate_limited  UInt32
)
ENGINE = MergeTree
ORDER BY (collector, at);

-- ---- Kafka engine tables (one raw JSON string per message) -------------------------------
CREATE TABLE IF NOT EXISTS live.kafka_user_status (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'lichess.user.status',
    kafka_group_name = 'clickhouse-lichess.user.status', kafka_format = 'JSONAsString', kafka_flush_interval_ms = 1000;
CREATE TABLE IF NOT EXISTS live.kafka_games_started (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'lichess.games.started',
    kafka_group_name = 'clickhouse-lichess.games.started', kafka_format = 'JSONAsString', kafka_flush_interval_ms = 1000;
CREATE TABLE IF NOT EXISTS live.kafka_games_finished (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'lichess.games.finished',
    kafka_group_name = 'clickhouse-lichess.games.finished', kafka_format = 'JSONAsString', kafka_flush_interval_ms = 1000;
CREATE TABLE IF NOT EXISTS live.kafka_games_details (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'lichess.games.details',
    kafka_group_name = 'clickhouse-lichess.games.details', kafka_format = 'JSONAsString', kafka_flush_interval_ms = 1000;
CREATE TABLE IF NOT EXISTS live.kafka_tv_moves (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'lichess.tv.moves',
    kafka_group_name = 'clickhouse-lichess.tv.moves', kafka_format = 'JSONAsString', kafka_flush_interval_ms = 1000;
CREATE TABLE IF NOT EXISTS live.kafka_tracked_players (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'lichess.tracked_players',
    kafka_group_name = 'clickhouse-lichess.tracked_players', kafka_format = 'JSONAsString', kafka_flush_interval_ms = 1000;
CREATE TABLE IF NOT EXISTS live.kafka_dlq (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'dlq.lichess',
    kafka_group_name = 'clickhouse-dlq.lichess', kafka_format = 'JSONAsString', kafka_flush_interval_ms = 1000;
CREATE TABLE IF NOT EXISTS live.kafka_collector_metrics (raw String)
ENGINE = Kafka SETTINGS kafka_broker_list = 'kafka:9092', kafka_topic_list = 'ops.collector_metrics',
    kafka_group_name = 'clickhouse-ops.collector_metrics', kafka_format = 'JSONAsString', kafka_flush_interval_ms = 1000;

-- ---- materialized views -------------------------------------------------------------------
CREATE MATERIALIZED VIEW IF NOT EXISTS live.mv_user_status TO live.user_status AS
SELECT
    JSONExtractString(raw, 'user_id') AS user_id,
    JSONExtractBool(raw, 'online') AS online,
    JSONExtractBool(raw, 'playing') AS playing,
    JSONExtractBool(raw, 'streaming') AS streaming,
    nullIf(JSONExtractString(raw, 'playing_id'), '') AS playing_id,
    parseDateTime64BestEffort(JSONExtractString(raw, 'polled_at'), 3, 'UTC') AS polled_at
FROM live.kafka_user_status;

CREATE MATERIALIZED VIEW IF NOT EXISTS live.mv_games_started TO live.game_events AS
SELECT
    JSONExtractString(raw, 'game_id') AS game_id,
    JSONExtractString(raw, 'event') AS event,
    JSONExtractString(raw, 'source') AS source,
    parseDateTime64BestEffortOrNull(JSONExtractString(raw, 'event_time'), 3, 'UTC') AS event_time,
    parseDateTime64BestEffort(JSONExtractString(raw, 'observed_at'), 3, 'UTC') AS observed_at,
    nullIf(JSONExtractString(raw, 'speed'), '') AS speed,
    JSONExtract(raw, 'rated', 'Nullable(Bool)') AS rated,
    nullIf(JSONExtractString(raw, 'white'), '') AS white,
    nullIf(JSONExtractString(raw, 'black'), '') AS black,
    JSONExtract(raw, 'white_rating', 'Nullable(UInt16)') AS white_rating,
    JSONExtract(raw, 'black_rating', 'Nullable(UInt16)') AS black_rating,
    nullIf(JSONExtractString(raw, 'status'), '') AS status,
    nullIf(JSONExtractString(raw, 'winner'), '') AS winner
FROM live.kafka_games_started;

CREATE MATERIALIZED VIEW IF NOT EXISTS live.mv_games_finished TO live.game_events AS
SELECT
    JSONExtractString(raw, 'game_id') AS game_id,
    JSONExtractString(raw, 'event') AS event,
    JSONExtractString(raw, 'source') AS source,
    parseDateTime64BestEffortOrNull(JSONExtractString(raw, 'event_time'), 3, 'UTC') AS event_time,
    parseDateTime64BestEffort(JSONExtractString(raw, 'observed_at'), 3, 'UTC') AS observed_at,
    nullIf(JSONExtractString(raw, 'speed'), '') AS speed,
    JSONExtract(raw, 'rated', 'Nullable(Bool)') AS rated,
    nullIf(JSONExtractString(raw, 'white'), '') AS white,
    nullIf(JSONExtractString(raw, 'black'), '') AS black,
    JSONExtract(raw, 'white_rating', 'Nullable(UInt16)') AS white_rating,
    JSONExtract(raw, 'black_rating', 'Nullable(UInt16)') AS black_rating,
    nullIf(JSONExtractString(raw, 'status'), '') AS status,
    nullIf(JSONExtractString(raw, 'winner'), '') AS winner
FROM live.kafka_games_finished;

CREATE MATERIALIZED VIEW IF NOT EXISTS live.mv_game_details TO live.game_details AS
SELECT
    JSONExtractString(raw, 'id') AS game_id,
    JSONExtractBool(raw, 'rated') AS rated,
    JSONExtractString(raw, 'variant') AS variant,
    lower(JSONExtractString(raw, 'speed')) AS speed,
    fromUnixTimestamp64Milli(JSONExtractInt(raw, 'created_at'), 'UTC') AS created_at,
    fromUnixTimestamp64Milli(JSONExtractInt(raw, 'last_move_at'), 'UTC') AS last_move_at,
    JSONExtractString(raw, 'status') AS status,
    coalesce(nullIf(JSONExtractString(raw, 'players', 'white', 'user', 'name'), ''),
             JSONExtractString(raw, 'players', 'white', 'user', 'id')) AS white,
    coalesce(nullIf(JSONExtractString(raw, 'players', 'black', 'user', 'name'), ''),
             JSONExtractString(raw, 'players', 'black', 'user', 'id')) AS black,
    nullIf(JSONExtractString(raw, 'players', 'white', 'user', 'title'), '') AS white_title,
    nullIf(JSONExtractString(raw, 'players', 'black', 'user', 'title'), '') AS black_title,
    JSONExtract(raw, 'players', 'white', 'rating', 'Nullable(UInt16)') AS white_elo,
    JSONExtract(raw, 'players', 'black', 'rating', 'Nullable(UInt16)') AS black_elo,
    JSONExtract(raw, 'players', 'white', 'rating_diff', 'Nullable(Int16)') AS white_rating_diff,
    JSONExtract(raw, 'players', 'black', 'rating_diff', 'Nullable(Int16)') AS black_rating_diff,
    nullIf(JSONExtractString(raw, 'winner'), '') AS winner,
    ifNull(nullIf(JSONExtractString(raw, 'opening', 'eco'), ''), '?') AS eco,
    JSONExtractString(raw, 'opening', 'name') AS opening_name,
    JSONExtract(raw, 'clock', 'initial', 'Nullable(UInt32)') AS base_s,
    JSONExtract(raw, 'clock', 'increment', 'Nullable(UInt32)') AS increment_s,
    toUInt16(length(splitByChar(' ', JSONExtractString(raw, 'moves')))
             * (JSONExtractString(raw, 'moves') != '')) AS ply_count
FROM live.kafka_games_details;

-- FR-CH3: finished rated standard games enter the unified fact as version 1 (live); the
-- monthly dump (version 2) replaces them (ADR-004). Termination follows Lichess's own PGN
-- mapping (lila modules/game/src/main/PgnDump.scala, checked against master).
CREATE MATERIALIZED VIEW IF NOT EXISTS live.mv_details_to_fct TO core.fct_games AS
SELECT
    game_id,
    '' AS month,
    created_at AS played_at,
    speed,
    base_s,
    increment_s,
    white,
    black,
    white_elo,
    black_elo,
    white_rating_diff,
    black_rating_diff,
    white_title,
    black_title,
    multiIf(winner = 'white', '1-0', winner = 'black', '0-1', '1/2-1/2') AS result,
    multiIf(
        status IN ('aborted', 'noStart'), 'Abandoned',
        status IN ('timeout', 'outoftime'), 'Time forfeit',
        status = 'insufficientMaterialClaim', 'Insufficient material',
        status = 'cheat', 'Rules infraction',
        status = 'unknownFinish', 'Unknown',
        'Normal'
    ) AS termination,
    CAST(NULL AS Nullable(String)) AS tournament_id,
    eco,
    splitByString(': ', opening_name)[1] AS opening_family,
    nullIf(arrayStringConcat(arraySlice(splitByString(': ', opening_name), 2), ': '), '') AS opening_variation,
    ply_count,
    false AS has_clock,
    false AS has_eval,
    'live' AS source,
    toUInt8(1) AS version
FROM live.game_details
WHERE rated AND variant = 'standard' AND status NOT IN ('created', 'started', 'aborted');

CREATE MATERIALIZED VIEW IF NOT EXISTS live.mv_tv_moves TO live.tv_moves AS
SELECT
    JSONExtractString(raw, 'game_id') AS game_id,
    JSONExtractString(raw, 'kind') AS kind,
    JSONExtractString(raw, 'fen') AS fen,
    nullIf(JSONExtractString(raw, 'last_move'), '') AS last_move,
    JSONExtract(raw, 'white_clock_s', 'Nullable(UInt32)') AS white_clock_s,
    JSONExtract(raw, 'black_clock_s', 'Nullable(UInt32)') AS black_clock_s,
    nullIf(JSONExtractString(raw, 'white'), '') AS white,
    nullIf(JSONExtractString(raw, 'black'), '') AS black,
    parseDateTime64BestEffort(JSONExtractString(raw, 'observed_at'), 3, 'UTC') AS observed_at
FROM live.kafka_tv_moves;

CREATE MATERIALIZED VIEW IF NOT EXISTS live.mv_tracked_players TO live.tracked_players AS
SELECT
    toDate(JSONExtractString(raw, 'tracked_on')) AS tracked_on,
    JSONExtractString(raw, 'speed') AS speed,
    toUInt8(JSONExtractUInt(raw, 'rank')) AS rank,
    JSONExtractString(raw, 'user_id') AS user_id,
    JSONExtractString(raw, 'username') AS username,
    toUInt16(JSONExtractUInt(raw, 'rating')) AS rating,
    nullIf(JSONExtractString(raw, 'title'), '') AS title
FROM live.kafka_tracked_players;

CREATE MATERIALIZED VIEW IF NOT EXISTS live.mv_dlq TO live.dlq AS
SELECT
    JSONExtractString(raw, 'source') AS source,
    nullIf(JSONExtractString(raw, 'key'), '') AS key,
    JSONExtractString(raw, 'payload') AS payload,
    JSONExtractString(raw, 'error') AS error,
    parseDateTime64BestEffort(JSONExtractString(raw, 'at'), 3, 'UTC') AS at
FROM live.kafka_dlq;

CREATE MATERIALIZED VIEW IF NOT EXISTS ops.mv_collector_metrics TO ops.collector_metrics AS
SELECT
    JSONExtractString(raw, 'collector') AS collector,
    parseDateTime64BestEffort(JSONExtractString(raw, 'at'), 3, 'UTC') AS at,
    JSONExtractUInt(raw, 'messages') AS messages,
    JSONExtractUInt(raw, 'dead_letters') AS dead_letters,
    toUInt32(JSONExtractUInt(raw, 'connections')) AS connections,
    toUInt32(JSONExtractUInt(raw, 'reconnects')) AS reconnects,
    toUInt32(JSONExtractUInt(raw, 'rate_limited')) AS rate_limited
FROM live.kafka_collector_metrics;
