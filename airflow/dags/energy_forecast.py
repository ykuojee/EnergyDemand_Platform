"""Explicit experimental model, automatically refreshed every 30 minutes."""
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator
from energy.orchestration import forecast_tasks as tasks

with DAG("energy_forecast_halfhourly", schedule="*/30 * * * *",
         start_date=datetime(2025, 1, 1, tzinfo=timezone.utc), catchup=False, max_active_runs=1,
         dagrun_timeout=timedelta(minutes=25),
         on_failure_callback=tasks.failure,
         default_args={"retries": 1, "retry_delay": timedelta(minutes=1), "on_failure_callback": tasks.failure},
         tags=["energy", "experimental", "forecast", "scheduled"]) as dag:
    nodes = [PythonOperator(task_id=name, python_callable=getattr(tasks, name))
             for name in ("begin", "ingest", "bronze", "deliver", "evaluate", "predict", "finish")]
    for first, second in zip(nodes, nodes[1:]):
        first >> second
