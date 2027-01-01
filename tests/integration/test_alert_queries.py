"""Alert SQL is tested against synthetic state only in a disposable schema."""
import importlib.util
import os
from pathlib import Path

import pytest
from test_warehouse_live import connection

pytestmark = pytest.mark.skipif(os.getenv("RUN_POSTGRES_TEST") != "1", reason="requires local PostgreSQL")
spec = importlib.util.spec_from_file_location("alert_queries", Path(__file__).resolve().parents[2] / "scripts/generate_alert_rules.py")
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def value(conn, uid):
    query = next(row[2] for row in module.RULES if row[0] == uid)
    return conn.execute(query).fetchone()[0]


def test_cycle_alert_covers_failure_missing_stale_and_running_over_deadline(connection):
    uid = "energy-cycle-failed"
    assert value(connection, uid) == 1
    connection.execute("INSERT INTO pipeline_runs(run_id,pipeline,started_at_utc,status) VALUES ('fixture','forecast_cycle',now(),'failed')")
    assert value(connection, uid) == 1
    connection.execute("UPDATE pipeline_runs SET status='success'")
    assert value(connection, uid) == 0
    connection.execute("UPDATE pipeline_runs SET started_at_utc=now()-interval '2 hours'")
    assert value(connection, uid) == 1
    connection.execute("UPDATE pipeline_runs SET status='running',started_at_utc=now()");
    assert value(connection, uid) == 0
    connection.execute("UPDATE pipeline_runs SET started_at_utc=now()-interval '26 minutes'")
    assert value(connection, uid) == 1


def test_service_alert_covers_missing_failed_and_stale_probes(connection):
    uid = "energy-service-down"
    assert value(connection, uid) == 5
    for service in ("api_ready", "minio_ready", "mlflow_http", "kafka_tcp", "airflow_web"):
        connection.execute("INSERT INTO service_probe_samples VALUES(now(),%s,'http','reachable','synthetic test only')", (service,))
    assert value(connection, uid) == 0
    connection.execute("UPDATE service_probe_samples SET state='unreachable' WHERE service='api_ready'")
    assert value(connection, uid) == 1
    connection.execute("UPDATE service_probe_samples SET observed_at_utc=now()-interval '3 minutes' WHERE service='mlflow_http'")
    assert value(connection, uid) == 2
