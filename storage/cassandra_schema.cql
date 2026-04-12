-- Keyspace and table names must match configs/platform.yaml (cassandra.*).

CREATE KEYSPACE IF NOT EXISTS risk_platform
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE risk_platform;

-- All completed event-time windows with computed risk and action
CREATE TABLE IF NOT EXISTS window_decisions (
    user_id text,
    window_start timestamp,
    window_end timestamp,
    event_count int,
    sum_amount double,
    max_amount double,
    risk_score int,
    action text,
    PRIMARY KEY ((user_id), window_start)
) WITH CLUSTERING ORDER BY (window_start DESC);

-- Subset of windows that require human or downstream workflow attention
CREATE TABLE IF NOT EXISTS alert_records (
    user_id text,
    window_start timestamp,
    window_end timestamp,
    event_count int,
    sum_amount double,
    max_amount double,
    risk_score int,
    action text,
    PRIMARY KEY ((user_id), window_start)
) WITH CLUSTERING ORDER BY (window_start DESC);
