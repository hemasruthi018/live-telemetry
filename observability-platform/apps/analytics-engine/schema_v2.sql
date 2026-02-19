-- Semantic Observation Model Schema (V2)

-- 1. Analysis Runs: Metadata for each analysis cycle
CREATE TABLE IF NOT EXISTS analysis_run (
    run_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    service_name TEXT NOT NULL,
    environment TEXT NOT NULL,
    analysis_start TIMESTAMP NOT NULL,
    analysis_end TIMESTAMP NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT now()
);

-- 2. Observations: Atomic facts about the system
CREATE TABLE IF NOT EXISTS observation (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id UUID REFERENCES analysis_run(run_id),

    service_name TEXT NOT NULL,
    environment TEXT NOT NULL,

    signal_type TEXT NOT NULL, 
    -- 'latency', 'error_rate', 'traffic', 'cpu', 'memory'

    metric_scope TEXT DEFAULT 'overall',

    direction TEXT NOT NULL, 
    -- 'increase', 'decrease', 'stable', 'spike', 'drop'

    severity FLOAT NOT NULL, 
    -- 0.0 to 1.0 (normalized)

    baseline_ref TEXT, 
    -- 'rolling_avg', 'absolute_threshold'

    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,

    summary TEXT NOT NULL, 
    -- Human-readable: "Latency increased by 50%"

    evidence JSONB, 
    -- { "current_value": 500, "threshold": 200 }

    confidence FLOAT NOT NULL DEFAULT 1.0,

    created_at TIMESTAMP NOT NULL DEFAULT now()
);

-- 3. Correlations: Relational insights
CREATE TABLE IF NOT EXISTS correlation (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    service_name TEXT NOT NULL,
    environment TEXT NOT NULL,

    correlation_type TEXT NOT NULL,
    -- 'degradation_after_deploy', 'cascade_failure'

    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,

    involved_observation_ids UUID[],

    summary TEXT NOT NULL,
    confidence FLOAT NOT NULL,

    created_at TIMESTAMP NOT NULL DEFAULT now()
);

-- Indexes for time-based querying
CREATE INDEX idx_run_time ON analysis_run(analysis_start);
CREATE INDEX idx_obs_time ON observation(window_start, window_end);
CREATE INDEX idx_obs_service ON observation(service_name);
