-- Drop existing tables for testing
-- DROP TABLE IF EXISTS session_metrics;
-- DROP TABLE IF EXISTS events;

-- Primary Table, Events
CREATE TABLE events (
    event_id VARCHAR(50) PRIMARY KEY,
    session_token VARCHAR(100) NOT NULL,
    event_type VARCHAR(50) NOT NULL,
    timestamp DATETIME NOT NULL,
    device_type VARCHAR(20),
    response_time_ms INTEGER
);

-- Group by Events, Time-Series
CREATE INDEX idx_events_session ON events (session_token);

CREATE INDEX idx_events_timestamp ON events (timestamp);

-- Session Metrics Table
CREATE TABLE session_metrics (
    session_token VARCHAR(100) PRIMARY KEY,
    total_events INTEGER NOT NULL,
    session_duration_seconds INTEGER NOT NULL,
    most_used_device VARCHAR(20),
    avg_latency_ms REAL
);