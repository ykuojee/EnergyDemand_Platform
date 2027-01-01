"""Finite Elexon ingestion, reconciliation, Gold, and warehouse DAGs."""
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

from energy.orchestration import tasks


def build_dag(dag_id, schedule, mode):
    with DAG(dag_id=dag_id, schedule=schedule, start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
             catchup=False, max_active_runs=1, default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
             tags=["energy", "batch"]) as dag:
        ingest = PythonOperator(task_id="ingest", python_callable=tasks.ingest, op_kwargs={"mode": mode})
        bronze = PythonOperator(task_id="bronze", python_callable=tasks.bronze)
        silver = PythonOperator(task_id="silver", python_callable=tasks.silver)
        verify = PythonOperator(task_id="verify", python_callable=tasks.verify)
        gold = PythonOperator(task_id="gold", python_callable=tasks.gold)
        warehouse = PythonOperator(task_id="warehouse", python_callable=tasks.warehouse)
        quality = PythonOperator(task_id="quality", python_callable=tasks.validate_kpis)
        ingest >> bronze >> silver >> verify >> gold >> warehouse >> quality
    return dag


energy_refresh = build_dag("energy_hourly_refresh", "@hourly", "refresh")
energy_backfill = build_dag("energy_manual_backfill", None, "backfill")
