"""Verify provisioned Grafana rules and current evaluation states locally."""
import argparse
import json
import os
from pathlib import Path

import requests


def local_session():
    env = dict(os.environ)
    path = Path(__file__).resolve().parents[1] / ".env"
    if path.exists():
        for line in path.read_text().splitlines():
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                env.setdefault(key, value)
    base = "http://127.0.0.1:" + env.get("GRAFANA_PORT", "13000")
    session = requests.Session()
    session.auth = (env.get("GRAFANA_ADMIN_USER", "energy_admin"), env.get("GRAFANA_ADMIN_PASSWORD", "energy_local_change_me"))
    return base, session


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reload", action="store_true")
    args = parser.parse_args()
    base, session = local_session()
    if args.reload:
        response = session.post(base + "/api/admin/provisioning/alerting/reload", timeout=30)
        response.raise_for_status()
    response = session.get(base + "/api/v1/provisioning/alert-rules", timeout=20)
    response.raise_for_status()
    rules = [row for row in response.json() if row.get("labels", {}).get("project") == "energy"]
    assert len(rules) == 5, "five provisioned rules required"
    assert all(not row["isPaused"] for row in rules)
    response = session.get(base + "/api/prometheus/grafana/api/v1/rules", timeout=20)
    response.raise_for_status()
    states = [{"name": row["name"], "state": row.get("state"), "health": row.get("health"),
               "lastEvaluation": row.get("lastEvaluation"), "lastError": row.get("lastError", "")}
              for group in response.json()["data"]["groups"] for row in group["rules"]
              if row.get("labels", {}).get("project") == "energy"]
    print(json.dumps({"status": "verified", "provisioned_rules": len(rules), "states": states}))


if __name__ == "__main__":
    main()
