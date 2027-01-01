BEGIN;
CREATE TABLE forecast_runs (
    model_version text NOT NULL,
    forecast_origin_utc timestamptz NOT NULL,
    generated_at_utc timestamptz NOT NULL,
    feature_set text NOT NULL CHECK (feature_set IN ('legacy', 'weekly_calendar')),
    status text NOT NULL CHECK (status = 'experimental'),
    expected_slots integer NOT NULL CHECK (expected_slots = 48),
    source_sha256 text NOT NULL CHECK (source_sha256 ~ '^[0-9a-f]{64}$'),
    model_source_sha256 text NOT NULL CHECK (model_source_sha256 ~ '^[0-9a-f]{64}$'),
    model_training_end_utc timestamptz NOT NULL,
    model_evaluation_end_utc timestamptz NOT NULL,
    inputs_snapshot jsonb NOT NULL CHECK (jsonb_typeof(inputs_snapshot) = 'array'),
    PRIMARY KEY (model_version, forecast_origin_utc),
    CHECK (model_training_end_utc <= forecast_origin_utc),
    CHECK (model_evaluation_end_utc <= forecast_origin_utc),
    CHECK (generated_at_utc >= forecast_origin_utc),
    CHECK (jsonb_array_length(inputs_snapshot) = expected_slots)
);
ALTER TABLE fact_forecast ADD CONSTRAINT forecast_prediction_finite
    CHECK (predicted_mw >= 0 AND predicted_mw < 'Infinity'::float8) NOT VALID;
-- Existing legacy facts are preserved; new publications are linked by the writer.
INSERT INTO schema_migrations(version) VALUES ('005_forecast_publication');
COMMIT;
