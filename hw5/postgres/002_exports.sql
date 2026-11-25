CREATE TABLE IF NOT EXISTS daily_exports (
    metric_date date PRIMARY KEY,
    source_calculated_at timestamptz NOT NULL,
    exported_at timestamptz NOT NULL
);
