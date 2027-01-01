"""Read-only FastAPI endpoints for measured electricity demand."""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from typing import Annotated, Literal

import psycopg
from fastapi import Depends, FastAPI, HTTPException, Query
from psycopg.rows import dict_row

from energy.catalog import load_catalog
from energy.ml.input_coverage import diagnose_inputs, LAGS

app = FastAPI(title="Energy Demand API", version="0.1.0")


def get_connection():
    try:
        with psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("POSTGRES_PORT", "15432")),
                             dbname=os.getenv("POSTGRES_DB", "energy"), user=os.getenv("ENERGY_READER_USER", "energy_reader"),
                             password=os.getenv("ENERGY_READER_PASSWORD", "energy_reader_local"),
                             connect_timeout=3, row_factory=dict_row) as conn:
            yield conn
    except psycopg.Error:
        raise HTTPException(status_code=503, detail="Database unavailable") from None


def utc(value: datetime):
    if value.tzinfo is None or value.utcoffset() is None:
        raise HTTPException(status_code=422, detail="Timestamps must include a timezone")
    return value.astimezone(timezone.utc)


def bounds(start: datetime, end: datetime):
    start, end = utc(start), utc(end)
    if end <= start or end - start > timedelta(days=366):
        raise HTTPException(status_code=422, detail="End must be after start; maximum range is 366 days")
    if any(v.minute not in (0, 30) or v.second or v.microsecond for v in (start, end)):
        raise HTTPException(status_code=422, detail="Boundaries must align to 30-minute UTC intervals")
    return start, end


Conn = Annotated[object, Depends(get_connection)]

CUBE_DIMENSIONS = {
    "total": (), "year": ("year",), "year_month": ("year", "month"),
    "year_month_day": ("year", "month"), "year_month_day_hour": ("year", "month"),
    "year_month_hour": ("year", "month"), "year_hour": ("year",), "hour": (),
    "month": ("month",), "month_hour": ("month",), "weekday": ("weekday",),
    "weekday_hour": ("weekday",), "year_month_weekday_hour": ("year", "month", "weekday"),
}
CubeLevel = Literal["total", "year", "year_month", "year_month_day", "year_month_day_hour",
                    "year_month_hour", "year_hour", "hour", "month", "month_hour",
                    "weekday", "weekday_hour", "year_month_weekday_hour"]


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/ready")
def ready(conn: Conn):
    with conn.cursor() as cur:
        cur.execute("SELECT 1 AS ready")
        cur.fetchone()
    return {"status": "ready", "database": "available"}


@app.get("/api/v1/catalog")
def catalog():
    try:
        return load_catalog()
    except (OSError, ValueError, TypeError, AttributeError):
        raise HTTPException(status_code=503, detail="Catalog unavailable") from None


@app.get("/api/v1/catalog/{asset_id}")
def catalog_asset(asset_id: str):
    for asset in catalog()["assets"]:
        if asset["id"] == asset_id:
            return asset
    raise HTTPException(status_code=404, detail="Catalog asset not found")


@app.get("/api/v1/demand/latest")
def latest(conn: Conn):
    with conn.cursor() as cur:
        cur.execute("SELECT dataset_id, event_time_utc, publish_time_utc, ingested_at_utc, demand_mw, source FROM vw_latest_demand WHERE dataset_id = %s", ("ATL",))
        row = cur.fetchone()
    now = datetime.now(timezone.utc)
    if not row:
        return {"data": None, "as_of_utc": now, "unit": "MW"}
    age = (now - row["event_time_utc"]).total_seconds()
    return {"data": row, "as_of_utc": now, "freshness_seconds": age, "stale": age > int(os.getenv("STALE_AFTER_SECONDS", "5400")), "mode": "real", "unit": "MW"}


@app.get("/api/v1/demand/history")
def history(start: datetime, end: datetime, conn: Conn, limit: int = Query(5000, ge=1, le=20000), offset: int = Query(0, ge=0, le=1000000)):
    start, end = bounds(start, end)
    with conn.cursor() as cur:
        cur.execute("SELECT f.event_time_utc, f.publish_time_utc, f.demand_mw, s.name AS source FROM fact_demand f JOIN dim_source s USING(source_key) WHERE f.dataset_id=%s AND f.event_time_utc >= %s AND f.event_time_utc < %s ORDER BY f.event_time_utc LIMIT %s OFFSET %s", ("ATL", start, end, limit + 1, offset))
        rows = cur.fetchall()
    return {"data": rows[:limit], "has_more": len(rows) > limit, "next_offset": offset + limit if len(rows) > limit else None, "start_utc": start, "end_utc_exclusive": end, "unit": "MW", "mode": "real"}


@app.get("/api/v1/kpis")
def kpis(start: datetime, end: datetime, conn: Conn):
    start, end = bounds(start, end)
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) AS observed_slots, avg(demand_mw) AS mean_mw, min(demand_mw) AS min_mw, max(demand_mw) AS max_mw, sum(demand_mw)*0.5 AS energy_mwh FROM fact_demand WHERE dataset_id=%s AND event_time_utc >= %s AND event_time_utc < %s", ("ATL", start, end))
        row = cur.fetchone()
        cur.execute("SELECT event_time_utc FROM fact_demand WHERE dataset_id=%s AND event_time_utc >= %s AND event_time_utc < %s ORDER BY demand_mw DESC,event_time_utc ASC LIMIT 1", ("ATL", start, end))
        peak = cur.fetchone()
    expected = int((end - start).total_seconds() / 1800)
    return {**row, "peak_time_utc": peak["event_time_utc"] if peak else None, "expected_slots": expected, "coverage": row["observed_slots"] / expected, "start_utc": start, "end_utc_exclusive": end, "mode": "real", "energy_unit": "MWh"}


@app.get("/api/v1/cube")
def cube(conn: Conn, level: CubeLevel = "year_month", year: int | None = Query(None, ge=1900, le=2200),
         month: int | None = Query(None, ge=1, le=12), weekday: int | None = Query(None, ge=1, le=7),
         limit: int = Query(10000, ge=1, le=10000)):
    filters = {"year": year, "month": month, "weekday": weekday}
    if any(value is not None and key not in CUBE_DIMENSIONS[level] for key, value in filters.items()):
        raise HTTPException(status_code=422, detail="Filter is not present at this cube level")
    where = ["cube_level = %s"]
    values = [level]
    for key, value in filters.items():
        if value is not None:
            where.append(f"{key} = %s")
            values.append(value)
    values.append(limit + 1)
    query = ("SELECT cube_level, year, month, local_date, weekday, local_hour, observed_slots, "
             "sum_demand_mw, mean_mw, min_mw, max_mw, observed_energy_mwh FROM vw_demand_cube WHERE "
             + " AND ".join(where) + " ORDER BY year, month, local_date, weekday, local_hour LIMIT %s")
    with conn.cursor() as cur:
        cur.execute(query, values)
        rows = cur.fetchall()
    return {"data": rows[:limit], "has_more": len(rows) > limit, "level": level,
            "timezone": "Europe/London", "demand_unit": "MW", "energy_unit": "MWh",
            "energy_scope": "observed_half_hours_only"}


@app.get("/api/v1/forecasts/evaluation")
def forecast_evaluation(conn: Conn):
    with conn.cursor() as cur:
        cur.execute("SELECT * FROM vw_forecast_scores ORDER BY (scored_slots>0) DESC,forecast_origin_utc DESC,model_version LIMIT 1")
        summary = cur.fetchone()
        points = []
        if summary:
            cur.execute("""SELECT target_time_utc,predicted_mw,actual_mw,actual_published_utc,evaluated_at_utc
                FROM forecast_evaluations WHERE model_version=%s AND forecast_origin_utc=%s ORDER BY target_time_utc""",
                (summary["model_version"], summary["forecast_origin_utc"]))
            points = cur.fetchall()
    return {"data": summary, "points": points, "unit": "MW", "mode": "prospective_evaluation",
            "actual_policy": "first_available_frozen"}


@app.get("/api/v1/forecasts/input-coverage")
def forecast_input_coverage(conn: Conn):
    with conn.cursor() as cur:
        cur.execute('SELECT feature_set FROM forecast_runs ORDER BY forecast_origin_utc DESC,generated_at_utc DESC,model_version LIMIT 1')
        model = cur.fetchone()
        if model is None:
            return {'data': None, 'scope': 'current_warehouse_recheck'}
        profile = model['feature_set']
        if profile not in LAGS:
            raise HTTPException(status_code=503, detail='Unsupported model feature contract')
        origin = datetime.now(timezone.utc)
        from energy.ml.forecasting import forecast_targets
        targets = forecast_targets(origin)
        cur.execute('''SELECT event_time_utc,publish_time_utc FROM fact_demand
            WHERE dataset_id=%s AND event_time_utc BETWEEN %s AND %s ORDER BY event_time_utc''',
            ('ATL', targets[0] - timedelta(hours=max(LAGS[profile])),
             targets[-1] - timedelta(hours=min(LAGS[profile]))))
        rows = cur.fetchall()
    return {'data': diagnose_inputs(rows, origin, profile), 'checked_at_utc': datetime.now(timezone.utc)}


@app.get("/api/v1/forecasts/latest")
def forecasts(conn: Conn, horizon: int = Query(48, ge=1, le=336)):
    with conn.cursor() as cur:
        cur.execute("""SELECT model_version,forecast_origin_utc,generated_at_utc,feature_set,status,
            expected_slots,published_slots,source_sha256,model_training_end_utc,model_evaluation_end_utc
            FROM forecast_runs ORDER BY forecast_origin_utc DESC,generated_at_utc DESC,model_version LIMIT 1""")
        metadata = cur.fetchone()
        if not metadata:
            return {"data": [], "run": None, "unit": "MW", "mode": "experimental_forecast"}
        cur.execute("""SELECT model_version,forecast_origin_utc,target_time_utc,horizon_steps,predicted_mw,lower_mw,upper_mw
            FROM fact_forecast WHERE model_version=%s AND forecast_origin_utc=%s ORDER BY target_time_utc LIMIT %s""",
            (metadata["model_version"], metadata["forecast_origin_utc"], horizon))
        rows = cur.fetchall()
    last_target = metadata["forecast_origin_utc"].replace(minute=(metadata["forecast_origin_utc"].minute // 30) * 30,
                                                        second=0, microsecond=0) + timedelta(hours=24)
    return {"data": rows, "run": metadata, "unit": "MW", "mode": "experimental_forecast",
            "as_of_utc": datetime.now(timezone.utc), "expired": last_target <= datetime.now(timezone.utc)}


@app.get("/api/v1/pipelines/status")
def pipelines(conn: Conn):
    with conn.cursor() as cur:
        cur.execute("SELECT run_id,pipeline,started_at_utc,ended_at_utc,status,row_count,error_type FROM pipeline_runs ORDER BY started_at_utc DESC LIMIT 20")
        rows = cur.fetchall()
    return {"data": rows, "as_of_utc": datetime.now(timezone.utc)}


@app.get('/api/v1/services/status')
def service_status(conn: Conn):
    with conn.cursor() as cur:
        cur.execute('''SELECT DISTINCT ON (service) service,probe_type,state,detail,observed_at_utc
            FROM service_probe_samples ORDER BY service,observed_at_utc DESC''')
        samples = {row['service']: row for row in cur.fetchall()}
    now = datetime.now(timezone.utc)
    expected = ('api_ready', 'kafka_tcp', 'nifi_tcp', 'minio_ready', 'airflow_web',
                'airflow_scheduler', 'mlflow_http', 'grafana_http', 'spark_streaming')
    rows = []
    for service in expected:
        row = samples.get(service)
        age = (now - row['observed_at_utc']).total_seconds() if row else None
        recent = age is not None and -10 <= age <= 90
        rows.append({'service': service, 'state': row['state'] if recent else 'unknown',
                     'reported_state': row['state'] if row else 'unknown',
                     'probe_type': row['probe_type'] if row else 'unsupported',
                     'detail': row['detail'] if recent else 'Probe missing or stale',
                     'observed_at_utc': row['observed_at_utc'] if row else None,
                     'age_seconds': age})
    return {'data': rows, 'as_of_utc': now, 'scope': 'network_and_reported_health_only'}


@app.get('/api/v1/platform/summary')
def platform_summary(conn: Conn):
    with conn.cursor() as cur:
        cur.execute('''SELECT count(*) AS observations,
            count(DISTINCT (dataset_id,event_time_utc)) AS distinct_keys,
            min(event_time_utc) AS first_observation_utc,max(event_time_utc) AS last_observation_utc
            FROM fact_demand WHERE dataset_id='ATL' ''')
        row = cur.fetchone()
    return {'data': row, 'as_of_utc': datetime.now(timezone.utc)}


@app.get("/api/v1/quality")
def quality(conn: Conn):
    with conn.cursor() as cur:
        cur.execute("SELECT local_date,observed_slots,expected_slots,coverage FROM vw_daily_demand WHERE dataset_id=%s ORDER BY local_date DESC LIMIT 31", ("ATL",))
        rows = cur.fetchall()
    return {"data": rows, "as_of_utc": datetime.now(timezone.utc), "timezone": "Europe/London"}


@app.get("/api/v1/alerts")
def alerts(conn: Conn):
    with conn.cursor() as cur:
        cur.execute("SELECT created_at_utc,target_time_utc,alert_type,message FROM fact_alert ORDER BY created_at_utc DESC LIMIT 100")
        return {"data": cur.fetchall()}
