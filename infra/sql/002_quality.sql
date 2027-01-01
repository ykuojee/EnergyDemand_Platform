BEGIN;

DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fact_demand_half_hour' AND conrelid = 'fact_demand'::regclass) THEN
        ALTER TABLE fact_demand ADD CONSTRAINT fact_demand_half_hour CHECK (
            extract(minute FROM event_time_utc AT TIME ZONE 'UTC') IN (0, 30)
            AND extract(second FROM event_time_utc AT TIME ZONE 'UTC') = 0
        );
    END IF;
END $$;

CREATE OR REPLACE VIEW vw_latest_demand AS
SELECT DISTINCT ON (dataset_id) f.*, s.name AS source, now() AS as_of_utc,
       extract(epoch FROM (now() - f.event_time_utc)) AS observation_age_seconds
FROM fact_demand f JOIN dim_source s USING (source_key)
ORDER BY dataset_id, event_time_utc DESC;

INSERT INTO schema_migrations(version) VALUES ('002_quality') ON CONFLICT DO NOTHING;
COMMIT;
