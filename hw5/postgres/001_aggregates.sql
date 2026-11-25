CREATE TABLE IF NOT EXISTS daily_metrics (
    metric_date date NOT NULL,
    metric_name text NOT NULL,
    dimension text NOT NULL DEFAULT '',
    metric_value double precision,
    calculated_at timestamptz NOT NULL,
    PRIMARY KEY (metric_date, metric_name, dimension)
);
