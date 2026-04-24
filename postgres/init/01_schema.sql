CREATE TABLE IF NOT EXISTS aggregates (
    metric_date   DATE        NOT NULL,
    metric_name   TEXT        NOT NULL,
    dimension     TEXT        NOT NULL DEFAULT '',
    value         DOUBLE PRECISION NOT NULL,
    computed_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (metric_date, metric_name, dimension)
);

CREATE INDEX IF NOT EXISTS idx_aggregates_date ON aggregates(metric_date);
CREATE INDEX IF NOT EXISTS idx_aggregates_metric ON aggregates(metric_name);
