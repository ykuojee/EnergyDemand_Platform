"""Verify the provisioned Grafana dashboard and execute its real datasource queries."""
import json
import os
from pathlib import Path
import time

import requests


def main():
    base = os.getenv("GRAFANA_URL", "http://127.0.0.1:13000").rstrip("/")
    session = requests.Session()
    session.auth = (os.getenv("GRAFANA_ADMIN_USER", "energy_admin"),
                    os.getenv("GRAFANA_ADMIN_PASSWORD", "energy_local_change_me"))
    health = session.get(f"{base}/api/health", timeout=10)
    health.raise_for_status()
    if health.json().get("database") != "ok":
        raise RuntimeError("Grafana database is not healthy")
    datasource = session.get(f"{base}/api/datasources/uid/energy-postgres/health", timeout=10)
    datasource.raise_for_status()
    if datasource.json().get("status") != "OK":
        raise RuntimeError("Grafana PostgreSQL datasource is not healthy")
    response = session.get(f"{base}/api/dashboards/uid/energy-monitoring", timeout=10)
    response.raise_for_status()
    deployed = response.json()["dashboard"]
    expected = json.loads(Path("infra/grafana/dashboards/energy-monitoring.json").read_text())
    if deployed.get("version") != expected.get("version"):
        raise RuntimeError("provisioned dashboard version differs from file")
    if [p["id"] for p in deployed["panels"]] != [p["id"] for p in expected["panels"]]:
        raise RuntimeError("provisioned panels differ from dashboard file")
    for actual, source in zip(deployed["panels"], expected["panels"]):
        if actual["title"] != source["title"] or actual["targets"][0]["rawSql"] != source["targets"][0]["rawSql"]:
            raise RuntimeError(f"panel {source['id']} does not match dashboard file")
    # Fixed historical interval makes the historical query check reproducible.
    results = []
    rolling_values = {}
    for panel in deployed["panels"]:
        target = dict(panel["targets"][0])
        target["intervalMs"] = 1800000
        target["maxDataPoints"] = 5000
        answer = session.post(f"{base}/api/ds/query", json={"from": "1735689600000", "to": "1738368000000", "queries": [target]}, timeout=30)
        answer.raise_for_status()
        result = answer.json()["results"]["A"]
        if result.get("error") or result.get("status", 200) >= 400:
            raise RuntimeError(f"panel {panel['id']} failed: {result.get('error', result)}")
        rows = sum(len(values[0]) if values else 0
                   for frame in result.get("frames", [])
                   for values in [frame.get("data", {}).get("values", [])])
        if panel["id"] in (2, 3, 4, 5, 6) and not rows:
            raise RuntimeError(f"panel {panel['id']} returned no rows")
        if panel["id"] in (2, 3):
            rolling_values[panel["id"]] = result["frames"][0]["data"]["values"][0][0]
        results.append({"panel": panel["id"], "rows": rows})
    if abs(rolling_values[2] * 336 / 100 + rolling_values[3] - 336) > 1e-6:
        raise RuntimeError("rolling coverage and missing counts do not agree")
    last_panel = deployed["panels"][-1]["targets"][0]
    now_ms = int(time.time() * 1000)
    recent = session.post(f"{base}/api/ds/query", json={"from": str(now_ms - 30 * 86400000), "to": str(now_ms), "queries": [last_panel]}, timeout=30)
    recent.raise_for_status()
    recent_result = recent.json()["results"]["A"]
    if recent_result.get("error") or recent_result.get("status", 200) >= 400:
        raise RuntimeError("recent warehouse load history query failed")
    recent_rows = sum(len(values[0]) if values else 0 for frame in recent_result.get("frames", [])
                      for values in [frame.get("data", {}).get("values", [])])
    print(json.dumps({"status": "verified", "dashboard": deployed["uid"], "panels": results,
                      "recent_warehouse_runs": recent_rows}))


if __name__ == "__main__":
    main()
