BEGIN;
-- Preserve missing positions in the 48-slot grid for partial publications.
UPDATE fact_forecast f SET horizon_steps = ceil(extract(epoch FROM (f.target_time_utc - f.forecast_origin_utc)) / 1800)::integer
FROM forecast_runs r
WHERE f.model_version=r.model_version AND f.forecast_origin_utc=r.forecast_origin_utc
  AND f.horizon_steps <> ceil(extract(epoch FROM (f.target_time_utc - f.forecast_origin_utc)) / 1800)::integer;
ALTER TABLE fact_forecast ADD CONSTRAINT forecast_horizon_grid
    CHECK (horizon_steps = ceil(extract(epoch FROM (target_time_utc - forecast_origin_utc)) / 1800)::integer) NOT VALID;
INSERT INTO schema_migrations(version) VALUES ('007_forecast_horizon');
COMMIT;
