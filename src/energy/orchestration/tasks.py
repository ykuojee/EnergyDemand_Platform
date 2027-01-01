"""Airflow-callable batch stages. All subprocess arguments are structured."""
from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import date, datetime
from pathlib import Path

from energy.ingestion.refresh import refresh_window

PROJECT_ROOT = Path(os.getenv("ENERGY_PROJECT_ROOT", "/opt/energy"))


def run_module(module, *args):
    """Run an existing CLI without a shell; return its last JSON output line."""
    result = subprocess.run([sys.executable, "-m", module, *args], cwd=PROJECT_ROOT,
                            check=True, capture_output=True, text=True)
    lines = [line for line in result.stdout.splitlines() if line.strip()]
    if not lines:
        raise ValueError(f"{module} produced no output")
    return json.loads(lines[-1])


def ingest(*, mode, dag_run=None, data_interval_end=None, **_):
    if mode == "backfill":
        conf = dag_run.conf if dag_run else {}
        if not isinstance(conf, dict) or not isinstance(conf.get("start"), str) or not isinstance(conf.get("end"), str):
            raise ValueError("manual backfill requires start and end ISO dates")
        start, end = date.fromisoformat(conf["start"]), date.fromisoformat(conf["end"])
        if start >= end:
            raise ValueError("start must be earlier than end")
        args = ["--start", start.isoformat(), "--end", end.isoformat()]
    elif mode == "refresh":
        if not isinstance(data_interval_end, datetime):
            raise ValueError("refresh requires a timezone-aware data interval end")
        start, end = refresh_window(data_interval_end, int(os.getenv("REFRESH_OVERLAP_HOURS", "48")))
        args = ["--start", start.isoformat(), "--end", end.isoformat(), "--refresh"]
    else:
        raise ValueError("invalid ingestion mode")
    return run_module("energy.ingestion.backfill", *args)


def bronze(**_):
    return run_module("energy.ingestion.bronze")


def silver(**_):
    result = run_module("energy.processing.snapshot", "--include-stream")
    return result["snapshot_id"]


def verify(*, ti, **_):
    snapshot = ti.xcom_pull(task_ids="silver")
    script = PROJECT_ROOT / "scripts" / "verify_silver.py"
    result = subprocess.run([sys.executable, str(script), snapshot], cwd=PROJECT_ROOT,
                            check=True, capture_output=True, text=True)
    report = json.loads(result.stdout.splitlines()[-1])
    if report.get("status") != "verified" or report.get("duplicate_keys") != 0:
        raise ValueError("Silver verification failed")
    return {"snapshot_id": snapshot, "rows": report["rows"]}


def gold(*, ti, **_):
    result = run_module("energy.processing.publish_gold", "--snapshot", ti.xcom_pull(task_ids="silver"))
    return {"gold_id": result["gold_id"], "counts": result["counts"]}


def warehouse(*, ti, **_):
    return run_module("energy.warehouse.loader", "--snapshot", ti.xcom_pull(task_ids="silver"))


def validate_kpis(**_):
    """Read a lightweight quality summary; no synthetic KPI or HTTP work."""
    import psycopg
    with psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("POSTGRES_PORT", "15432")),
                         dbname=os.getenv("POSTGRES_DB", "energy"), user=os.getenv("POSTGRES_USER", "energy_local"),
                         password=os.getenv("POSTGRES_PASSWORD", "local_only_change_me")) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*), max(event_time_utc) FROM fact_demand WHERE dataset_id = %s", ("ATL",))
            count, latest = cur.fetchone()
            if count == 0:
                raise ValueError("warehouse contains no ATL observations")
            cur.execute("SELECT observed_slots, expected_slots, coverage FROM vw_daily_demand WHERE dataset_id = %s ORDER BY local_date DESC LIMIT 1", ("ATL",))
            observed, expected, coverage = cur.fetchone()
            return {"count": count, "latest_utc": latest.isoformat(), "latest_day_observed": observed,
                    "latest_day_expected": expected, "latest_day_coverage": float(coverage)}
