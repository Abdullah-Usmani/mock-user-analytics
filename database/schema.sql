-- Drop existing tables upon initialisation
DROP TABLE IF EXISTS fact_session_metrics;

DROP TABLE IF EXISTS fact_events;

DROP TABLE IF EXISTS dim_devices;

DROP TABLE IF EXISTS dim_locations;

DROP TABLE IF EXISTS dim_tenants;

-- DIMENSION TABLES
CREATE TABLE dim_tenants (
    tenant_id VARCHAR(50) PRIMARY KEY,
    tenant_name VARCHAR(100) NOT NULL,
    subscription_tier VARCHAR(20)
);

CREATE TABLE dim_locations (
    location_id VARCHAR(50) PRIMARY KEY,
    country VARCHAR(100) NOT NULL,
    city VARCHAR(100)
);

CREATE TABLE dim_devices (
    device_id VARCHAR(50) PRIMARY KEY,
    device_category VARCHAR(50),
    os VARCHAR(50),
    browser VARCHAR(50)
);

-- FACT TABLES
CREATE TABLE fact_events (
    event_id VARCHAR(50) PRIMARY KEY,
    session_token VARCHAR(100) NOT NULL,
    tenant_id VARCHAR(50) NOT NULL,
    location_id VARCHAR(50),
    device_id VARCHAR(50),
    event_type VARCHAR(50) NOT NULL,
    timestamp DATETIME NOT NULL,
    response_time_ms INTEGER,

-- Unstructured JSON payload for custom event parameters

event_payload JSON, 
    FOREIGN KEY (tenant_id) REFERENCES dim_tenants(tenant_id),
    FOREIGN KEY (device_id) REFERENCES dim_devices(device_id),
    FOREIGN KEY (location_id) REFERENCES dim_locations(location_id)
);

CREATE TABLE fact_session_metrics (
    session_token VARCHAR(100) PRIMARY KEY,
    tenant_id VARCHAR(50) NOT NULL,
    primary_device_id VARCHAR(50),
    primary_location_id VARCHAR(50),
    total_events INTEGER NOT NULL,
    session_duration_seconds INTEGER NOT NULL,
    avg_latency_ms REAL,
    FOREIGN KEY (tenant_id) REFERENCES dim_tenants (tenant_id),
    FOREIGN KEY (primary_device_id) REFERENCES dim_devices (device_id),
    FOREIGN KEY (primary_location_id) REFERENCES dim_locations (location_id)
);

-- INDEXING
CREATE INDEX idx_fact_events_session ON fact_events (session_token);

CREATE INDEX idx_fact_events_tenant ON fact_events (tenant_id);

CREATE INDEX idx_fact_events_time ON fact_events (timestamp);