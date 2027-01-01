"""Verify the provisioned service dashboard against actual recorded samples."""
import json
import os

import psycopg
import requests

EXPECTED = {"airflow_web", "airflow_scheduler", "kafka_tcp", "nifi_tcp", "minio_ready",
            "api_ready", "mlflow_http", "grafana_http", "spark_streaming"}


def main():
    base = os.getenv("GRAFANA_URL", "http://127.0.0.1:13000").rstrip("/")
    session = requests.Session()
    session.auth = (os.getenv("GRAFANA_ADMIN_USER", "energy_admin"), os.getenv("GRAFANA_ADMIN_PASSWORD", "energy_local_change_me"))
    response = session.get(f"{base}/api/dashboards/uid/energy-services", timeout=10)
    response.raise_for_status()
    panels = response.json()["dashboard"]["panels"]
    query = next(panel for panel in panels if panel["id"] == 1)["targets"][0]
    result = session.post(f"{base}/api/ds/query", json={"from": "now-1h", "to": "now", "queries": [query]}, timeout=15)
    result.raise_for_status()
    data = result.json()["results"]["A"]
    if data.get("error") or data.get("status", 200) >= 400:
        raise ValueError("Grafana service observation query failed")
    frame = data["frames"][0]
    columns = {field["name"]: values for field, values in zip(frame["schema"]["fields"], frame["data"]["values"])}
    states = dict(zip(columns["service"], columns["state"]))
    if set(states) != EXPECTED or states["spark_streaming"] != "unknown":
        raise ValueError("unexpected services or Spark state")
    if any(age is None or age > 90 or age < -10 for age in columns["sample_age_seconds"]):
        raise ValueError("collector samples are missing or stale")
    history_query = next(panel for panel in panels if panel["id"] == 2)["targets"][0]
    history_response = session.post(f"{base}/api/ds/query", json={"from": "now-1h", "to": "now", "queries": [history_query]}, timeout=15)
    history_response.raise_for_status()
    history = history_response.json()["results"]["A"]
    if history.get("error") or history.get("status", 200) >= 400:
        raise ValueError("Grafana service history query failed")
    with psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("POSTGRES_PORT", "15432")),
                         dbname=os.getenv("POSTGRES_DB", "energy"), user=os.getenv("ENERGY_MONITOR_USER", "energy_monitor"),
                         password=os.getenv("ENERGY_MONITOR_PASSWORD", "energy_monitor_local")) as conn:
        privileges = conn.execute("SELECT has_table_privilege(current_user, 'public.service_probe_samples', 'INSERT'), has_table_privilege(current_user, 'public.service_probe_samples', 'UPDATE'), has_table_privilege(current_user, 'public.fact_demand', 'INSERT')").fetchone()
    if privileges != (True, False, False):
        raise ValueError("collector role has unexpected write privileges")
    print(json.dumps({"status": "verified", "states": states, "collector_privileges": "insert_probe_only_checked"}))


if __name__ == "__main__":
    main()
