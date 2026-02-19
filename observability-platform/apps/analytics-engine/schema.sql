-- Analytics Database Schema

CREATE TABLE IF NOT EXISTS metric_summaries (
    id SERIAL PRIMARY KEY,
    timestamp TIMESTAMP WITHOUT TIME ZONE DEFAULT NOW(),
    service_name VARCHAR(50) NOT NULL,
    window_duration VARCHAR(10) NOT NULL, -- '5m', '1h'
    
    -- Metrics (Aggregated)
    avg_error_rate FLOAT,
    p95_latency_ms FLOAT,
    avg_traffic_rpm FLOAT,
    cpu_usage_percent FLOAT,
    memory_usage_mb FLOAT,
    
    -- Analysis
    status VARCHAR(20), -- 'HEALTHY', 'DEGRADED', 'CRITICAL'
    analysis_text TEXT  -- Human readable summary "Error rate spiked..."
);

CREATE TABLE IF NOT EXISTS alerts_history (
    id SERIAL PRIMARY KEY,
    start_time TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    end_time TIMESTAMP WITHOUT TIME ZONE,
    alert_name VARCHAR(100) NOT NULL,
    service_name VARCHAR(50),
    severity VARCHAR(20),
    summary TEXT,
    description TEXT
);

CREATE INDEX idx_metrics_service_time ON metric_summaries(service_name, timestamp);
CREATE INDEX idx_alerts_service_time ON alerts_history(service_name, start_time);

CREATE TABLE IF NOT EXISTS active_incident (
    service_name TEXT PRIMARY KEY,
    jira_issue_key TEXT,
    created_at TIMESTAMP DEFAULT now(),
    status TEXT
);

-- Source of Truth: Current state of each service (upserted every 30s by analytics-engine)
CREATE TABLE IF NOT EXISTS service_current_state (
    service_name TEXT PRIMARY KEY,
    environment TEXT,
    error_rate FLOAT,
    p95_latency FLOAT,
    traffic_rpm FLOAT,
    error_rate_status TEXT,
    latency_status TEXT,
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    
    -- Scenario State (Phase 2 additions)
    current_scenario VARCHAR(50),      -- 'steady', 'ramp', 'spike', 'burst'
    scenario_start_time TIMESTAMP,     -- When this scenario started
    scenario_duration_seconds FLOAT,   -- Live duration of valid scenario
    
    computed_at TIMESTAMP
);

-- Semantic Observation Model (V2)

CREATE TABLE IF NOT EXISTS analysis_run (
    run_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    service_name TEXT NOT NULL,
    environment TEXT NOT NULL,
    analysis_start TIMESTAMP NOT NULL,
    analysis_end TIMESTAMP NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS observation (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id UUID REFERENCES analysis_run(run_id),
    service_name TEXT NOT NULL,
    environment TEXT NOT NULL,
    signal_type TEXT NOT NULL,
    metric_scope TEXT DEFAULT 'overall',
    direction TEXT NOT NULL,
    severity FLOAT NOT NULL,
    baseline_ref TEXT,
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    summary TEXT NOT NULL,
    evidence JSONB,
    confidence FLOAT NOT NULL DEFAULT 1.0,
    created_at TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS correlation (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    service_name TEXT NOT NULL,
    environment TEXT NOT NULL,
    correlation_type TEXT NOT NULL,
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    involved_observation_ids UUID[],
    summary TEXT NOT NULL,
    confidence FLOAT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_run_time ON analysis_run(analysis_start);
CREATE INDEX IF NOT EXISTS idx_obs_time ON observation(window_start, window_end);

-- Historical Events (Phase 1)
CREATE TABLE IF NOT EXISTS historical_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    service_name TEXT NOT NULL,
    environment TEXT NOT NULL,
    scenario TEXT NOT NULL,         -- 'steady', 'ramp', 'spike', 'burst'
    start_time TIMESTAMP NOT NULL,
    end_time TIMESTAMP NOT NULL,
    duration_seconds FLOAT NOT NULL,
    
    -- Event Metrics
    mean_traffic_rpm FLOAT,
    peak_latency_ms FLOAT,
    traffic_variance FLOAT,
    traffic_slope FLOAT,            -- For ramp detection
    
    created_at TIMESTAMP DEFAULT now()
);

-- Event Statistics (Phase 2 & 3)
CREATE TABLE IF NOT EXISTS event_statistics (
    service_name TEXT NOT NULL,
    scenario TEXT NOT NULL,         -- 'steady', 'ramp', 'spike', 'burst'
    
    -- Aggregated Stats
    avg_duration FLOAT DEFAULT 0,
    std_duration FLOAT DEFAULT 0,
    
    avg_traffic FLOAT DEFAULT 0,
    avg_peak_latency FLOAT DEFAULT 0,
    
    avg_variance FLOAT DEFAULT 0,   -- For burst detection
    avg_slope FLOAT DEFAULT 0,      -- For ramp detection
    
    sample_count INT DEFAULT 0,
    
    -- Learning Control
    frozen BOOLEAN DEFAULT FALSE,
    last_updated TIMESTAMP DEFAULT now(),
    
    PRIMARY KEY (service_name, scenario)
);


CREATE INDEX IF NOT EXISTS idx_hist_event_svc_time ON historical_events(service_name, start_time);


-- Event Transitions (Phase 3)
CREATE TABLE IF NOT EXISTS event_transitions (
    service_name TEXT NOT NULL,
    from_event TEXT NOT NULL,
    to_event TEXT NOT NULL,
    transition_count INTEGER DEFAULT 0,
    probability FLOAT DEFAULT 0.0,
    frozen BOOLEAN DEFAULT FALSE,
    updated_at TIMESTAMP DEFAULT now(),
    PRIMARY KEY (service_name, from_event, to_event)
);


