"""Manual bounded Delta demonstration; no network ingestion is triggered."""
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

from energy.orchestration import delta_tasks, tasks

with DAG("energy_delta_manual", schedule=None, start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
         catchup=False, max_active_runs=1,
         default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
         tags=["energy", "delta", "manual"]) as dag:
    bronze = PythonOperator(task_id="delta_bronze", python_callable=delta_tasks.bronze)
    reference = PythonOperator(task_id="reference_silver", python_callable=delta_tasks.reference)
    silver = PythonOperator(task_id="delta_silver", python_callable=delta_tasks.silver)
    gold = PythonOperator(task_id="delta_gold", python_callable=delta_tasks.gold)
    warehouse = PythonOperator(task_id="delta_warehouse", python_callable=delta_tasks.warehouse)
    quality = PythonOperator(task_id="warehouse_quality", python_callable=tasks.validate_kpis)
    bronze >> reference >> silver >> gold >> warehouse >> quality
