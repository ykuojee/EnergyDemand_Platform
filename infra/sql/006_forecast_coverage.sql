BEGIN;
ALTER TABLE forecast_runs ADD COLUMN published_slots integer NOT NULL DEFAULT 48
    CHECK (published_slots BETWEEN 1 AND 48);
-- Replace only the original complete-input constraint; preserve all provenance.
DO $$
DECLARE item record;
BEGIN
    FOR item IN SELECT conname FROM pg_constraint
        WHERE conrelid = 'forecast_runs'::regclass AND contype = 'c'
          AND pg_get_constraintdef(oid) LIKE '%jsonb_array_length%'
    LOOP
        EXECUTE format('ALTER TABLE forecast_runs DROP CONSTRAINT %I', item.conname);
    END LOOP;
END $$;
ALTER TABLE forecast_runs ADD CONSTRAINT forecast_input_coverage
    CHECK (jsonb_array_length(inputs_snapshot) = published_slots);
INSERT INTO schema_migrations(version) VALUES ('006_forecast_coverage');
COMMIT;
