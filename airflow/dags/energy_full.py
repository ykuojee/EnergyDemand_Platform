"""Manual Delta-to-warehouse-to-MLflow DAG; NiFi ingestion is external."""
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

from energy.orchestration import delta_tasks, ml_tasks, tasks

with DAG("energy_full_manual", schedule=None, start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
         catchup=False, max_active_runs=1, default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
         tags=["energy", "delta", "mlflow", "manual"]) as dag:
    bronze = PythonOperator(task_id="delta_bronze", python_callable=delta_tasks.bronze)
    reference = PythonOperator(task_id="reference_silver", python_callable=delta_tasks.reference)
    silver = PythonOperator(task_id="delta_silver", python_callable=delta_tasks.silver)
    gold = PythonOperator(task_id="delta_gold", python_callable=delta_tasks.gold)
    warehouse = PythonOperator(task_id="delta_warehouse", python_callable=delta_tasks.warehouse)
    quality = PythonOperator(task_id="warehouse_quality", python_callable=tasks.validate_kpis)
    backtest = PythonOperator(task_id="ml_backtest", python_callable=ml_tasks.backtest)
    bronze >> reference >> silver >> gold >> warehouse >> quality >> backtest
