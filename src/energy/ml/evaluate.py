"""Freeze first available actuals for prospectively published predictions."""
import json
import os
from datetime import datetime, timezone

import psycopg


def evaluate_forecasts(conn, as_of):
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError("evaluation time must include a timezone")
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute("""INSERT INTO forecast_evaluations
                (model_version,forecast_origin_utc,target_time_utc,evaluated_at_utc,predicted_mw,
                 actual_mw,actual_published_utc,actual_ingested_utc,actual_payload_hash,
                 baseline_48h_mw,baseline_weekly_mw)
                SELECT p.model_version,p.forecast_origin_utc,p.target_time_utc,%s,p.predicted_mw,
                    f.demand_mw,f.publish_time_utc,f.ingested_at_utc,f.payload_hash,
                    (i.value->>'seasonal_mw')::double precision,(i.value->>'weekly_mw')::double precision
                FROM fact_forecast p JOIN forecast_runs r USING(model_version,forecast_origin_utc)
                JOIN fact_demand f ON f.dataset_id='ATL' AND f.event_time_utc=p.target_time_utc
                LEFT JOIN LATERAL (
                    SELECT value FROM jsonb_array_elements(r.inputs_snapshot)
                    WHERE (value->>'target_time_utc')::timestamptz=p.target_time_utc LIMIT 1
                ) i ON true
                WHERE p.target_time_utc <= %s AND f.publish_time_utc <= %s AND f.ingested_at_utc <= %s
                    AND r.generated_at_utc < p.target_time_utc
                ON CONFLICT DO NOTHING""", (as_of,) * 4)
            inserted = cur.rowcount
            cur.execute("SELECT count(*) FROM forecast_evaluations")
            total = cur.fetchone()[0]
    return {"status": "evaluated", "new_scores": inserted, "total_scores": total, "as_of_utc": as_of.isoformat(),
            "actual_policy": "first_available_frozen"}


def main():
    with psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("POSTGRES_PORT", "15432")),
            dbname=os.getenv("POSTGRES_DB", "energy"), user=os.getenv("POSTGRES_USER", "energy_local"),
            password=os.getenv("POSTGRES_PASSWORD", "local_only_change_me"), autocommit=True) as conn:
        print(json.dumps(evaluate_forecasts(conn, datetime.now(timezone.utc))))


if __name__ == "__main__":
    main()
