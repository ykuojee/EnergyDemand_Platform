"""Execute all provisioned forecast dashboard SQL through Grafana's real datasource."""
import json
import time
from pathlib import Path

from verify_operational_alerts import local_session


def main():
    base, session = local_session()
    response = session.get(base + "/api/dashboards/uid/energy-forecast-ops", timeout=15)
    response.raise_for_status()
    panels = response.json()["dashboard"]["panels"]
    assert len(panels) == 7
    queries = []
    for index, panel in enumerate(panels):
        target = dict(panel["targets"][0])
        target.update(refId=str(index), datasource={"type": "postgres", "uid": "energy-postgres"},
                      intervalMs=1000, maxDataPoints=1000)
        queries.append(target)
    now = int(time.time() * 1000)
    response = session.post(base + "/api/ds/query", json={"from": str(now-172800000), "to": str(now), "queries": queries}, timeout=30)
    response.raise_for_status()
    results = response.json()["results"]
    assert len(results) == 7
    assert all(not row.get("error") and row.get("status", 200) == 200 for row in results.values()), "Grafana query failed"
    print(json.dumps({"status": "verified", "dashboard": "energy-forecast-ops", "queries": len(results),
                      "panels": [panel["title"] for panel in panels]}))


if __name__ == "__main__":
    main()
