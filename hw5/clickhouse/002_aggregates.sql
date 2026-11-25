CREATE TABLE IF NOT EXISTS daily_metrics (
    metric_date Date32,
    metric_name LowCardinality(String),
    dimension String,
    metric_value Nullable(Float64),
    calculated_at DateTime64(6, 'UTC')
)
ENGINE = MergeTree
PARTITION BY metric_date
ORDER BY (metric_date, metric_name, dimension);

CREATE TABLE IF NOT EXISTS daily_metrics_staging AS daily_metrics
ENGINE = MergeTree
PARTITION BY metric_date
ORDER BY (metric_date, metric_name, dimension);
