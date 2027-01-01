BEGIN;
CREATE TABLE IF NOT EXISTS service_probe_samples (
    observed_at_utc timestamptz NOT NULL,
    service text NOT NULL CHECK (service IN ('airflow_web', 'airflow_scheduler', 'kafka_tcp', 'nifi_tcp', 'minio_ready', 'api_ready', 'mlflow_http', 'grafana_http', 'spark_streaming')),
    probe_type text NOT NULL CHECK (probe_type IN ('http', 'tcp', 'scheduler', 'unsupported')),
    state text NOT NULL CHECK (state IN ('reachable', 'unreachable', 'healthy', 'unhealthy', 'unknown')),
    detail text NOT NULL CHECK (length(detail) <= 120)
);
CREATE INDEX IF NOT EXISTS idx_service_probe_latest ON service_probe_samples (service, observed_at_utc DESC);
INSERT INTO schema_migrations(version) VALUES ('004_service_monitor') ON CONFLICT DO NOTHING;
COMMIT;
