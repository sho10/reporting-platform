CREATE DATABASE IF NOT EXISTS reporting;

CREATE TABLE IF NOT EXISTS reporting.events (
    id UUID, account_id String, event_type LowCardinality(String), duration Float64,
    status UInt16, timestamp DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(timestamp)
ORDER BY (account_id, timestamp, id)
TTL toDateTime(timestamp) + INTERVAL 90 DAY;
