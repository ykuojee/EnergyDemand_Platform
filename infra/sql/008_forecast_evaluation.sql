BEGIN;
ALTER TABLE forecast_runs ADD COLUMN request_id text UNIQUE;
CREATE TABLE forecast_evaluations (
    model_version text NOT NULL,
    forecast_origin_utc timestamptz NOT NULL,
    target_time_utc timestamptz NOT NULL,
    evaluated_at_utc timestamptz NOT NULL,
    predicted_mw double precision NOT NULL,
    actual_mw double precision NOT NULL CHECK (actual_mw >= 0 AND actual_mw < 'Infinity'::float8),
    actual_published_utc timestamptz NOT NULL,
    actual_ingested_utc timestamptz NOT NULL,
    actual_payload_hash text NOT NULL,
    baseline_48h_mw double precision,
    baseline_weekly_mw double precision,
    PRIMARY KEY (model_version, forecast_origin_utc, target_time_utc),
    FOREIGN KEY (model_version,forecast_origin_utc,target_time_utc)
        REFERENCES fact_forecast(model_version,forecast_origin_utc,target_time_utc),
    CHECK (forecast_origin_utc < target_time_utc),
    CHECK (evaluated_at_utc >= target_time_utc AND evaluated_at_utc >= actual_published_utc
           AND evaluated_at_utc >= actual_ingested_utc)
);
CREATE VIEW vw_forecast_scores AS
SELECT r.model_version,r.forecast_origin_utc,r.generated_at_utc,r.published_slots,r.expected_slots,
    count(e.target_time_utc)::integer AS scored_slots,
    max(e.evaluated_at_utc) AS last_evaluated_at_utc,
    avg(abs(e.predicted_mw-e.actual_mw)) AS mae_mw,
    sqrt(avg(power(e.predicted_mw-e.actual_mw,2))) AS rmse_mw,
    avg(abs(e.baseline_48h_mw-e.actual_mw)) AS baseline_48h_mae_mw,
    count(e.baseline_48h_mw)::integer AS baseline_48h_slots,
    avg(abs(e.baseline_weekly_mw-e.actual_mw)) AS baseline_weekly_mae_mw,
    count(e.baseline_weekly_mw)::integer AS baseline_weekly_slots
FROM forecast_runs r LEFT JOIN forecast_evaluations e USING(model_version,forecast_origin_utc)
GROUP BY r.model_version,r.forecast_origin_utc;
INSERT INTO schema_migrations(version) VALUES ('008_forecast_evaluation');
COMMIT;
