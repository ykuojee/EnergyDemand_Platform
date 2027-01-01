"""Scheduled bounded collection, verified Delta delivery, scoring and inference."""
import json
import os
import re
import signal
import subprocess
from contextlib import suppress
from datetime import datetime, timedelta, timezone

from energy.orchestration.tasks import PROJECT_ROOT


def run_stage(module, *args):
    executable = os.getenv("ENERGY_DELTA_PYTHON", "/opt/energy-venv/bin/python")
    folder = PROJECT_ROOT / "data" / "forecast-cycle-logs"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / (module.rsplit(".", 1)[-1] + "-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f") + ".log")
    with path.open("w") as output:
        process = subprocess.Popen([executable, "-m", module, *args], cwd=PROJECT_ROOT,
                                   stdout=output, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            returncode = process.wait(timeout=1200)
        except BaseException:
            # Airflow cancellation must not leave a Spark JVM or writer lock alive.
            with suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGTERM)
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                with suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGKILL)
                process.wait(timeout=15)
            raise
    if returncode:
        raise RuntimeError(f"{module} failed; inspect {path.name}")
    lines = [line for line in path.read_text().splitlines() if line.strip().startswith("{")]
    if not lines:
        raise ValueError("stage returned no structured result")
    return json.loads(lines[-1])


def cycle_id(dag_run):
    return "forecast-cycle:" + dag_run.run_id


def update_run(dag_run, status, rows=None, error=None):
    from energy.processing.delta_worker import connect_database
    with connect_database() as conn:
        conn.execute("""INSERT INTO pipeline_runs(run_id,pipeline,started_at_utc,status)
            VALUES (%s,'forecast_cycle',now(),'running') ON CONFLICT DO NOTHING""", (cycle_id(dag_run),))
        if status != "running":
            conn.execute("UPDATE pipeline_runs SET status=%s,ended_at_utc=now(),row_count=%s,error_type=%s WHERE run_id=%s",
                         (status, rows, error, cycle_id(dag_run)))


def begin(*, dag_run, **_):
    model = os.getenv("ENERGY_FORECAST_RUN_ID", "")
    if not re.fullmatch(r"[0-9a-f]{32}", model):
        raise ValueError("configure an explicit experimental ENERGY_FORECAST_RUN_ID")
    update_run(dag_run, "running")


def ingest(**_):
    today = datetime.now(timezone.utc).date()
    return run_stage("energy.ingestion.backfill", "--start", (today - timedelta(days=9)).isoformat(),
                     "--end", (today + timedelta(days=1)).isoformat(), "--refresh")


def bronze(**_):
    return run_stage("energy.ingestion.bronze")


def deliver(**_):
    result = run_stage("energy.processing.delta_worker", "--once")
    if result.get("status") not in ("success", "unchanged"):
        raise ValueError("verified Delta delivery did not succeed")
    return result


def evaluate(**_):
    return run_stage("energy.ml.evaluate")


def predict(*, dag_run, **_):
    return run_stage("energy.ml.predict", "--run", os.environ["ENERGY_FORECAST_RUN_ID"],
                     "--allow-partial", "--request-id", cycle_id(dag_run))


def finish(*, dag_run, ti, **_):
    result = ti.xcom_pull(task_ids="predict")
    update_run(dag_run, "success", rows=result["rows"])
    return {"status": "success", "forecasts": result["rows"]}


def failure(context):
    update_run(context["dag_run"], "failed", error=type(context.get("exception")).__name__)
