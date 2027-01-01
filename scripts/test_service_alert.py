"""Opt-in bounded API outage verifies Grafana firing and recovery, then restores API."""
import json
import argparse
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

from verify_operational_alerts import local_session

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-dir', type=Path, default=ROOT / 'data/operations-2026-12-29')
    args = parser.parse_args()
    base, session = local_session()
    events = []
    def observe():
        result = session.get(base + "/api/prometheus/grafana/api/v1/rules", timeout=15)
        result.raise_for_status()
        rows = [rule for group in result.json()["data"]["groups"] for rule in group["rules"]
                if rule["name"] == "Essential Energy service unavailable"]
        if len(rows) != 1 or rows[0].get("health") != "ok":
            raise ValueError("service alert unavailable or query error")
        value = {"at_utc": datetime.now(timezone.utc).isoformat(), "state": rows[0]["state"]}
        events.append(value)
        print(json.dumps(value), flush=True)
        return value["state"]
    def wait_state(expected):
        deadline = time.monotonic() + 240
        while time.monotonic() < deadline:
            if observe() == expected:
                return
            time.sleep(15)
        raise TimeoutError("expected Grafana state not observed")
    compose = ["docker", "compose", "--profile", "core", "--profile", "dashboard"]
    assert observe() == "inactive", "service alert must start healthy"
    try:
        subprocess.run(compose + ["stop", "api"], cwd=ROOT, check=True, timeout=60)
        wait_state("firing")
    finally:
        subprocess.run(compose + ["up", "-d", "--wait", "api"], cwd=ROOT, check=True, timeout=120)
    wait_state("inactive")
    path = args.output_dir
    path.mkdir(parents=True, exist_ok=True)
    (path / "service-alert-recovery.json").write_text(json.dumps({"status": "verified", "events": events}, indent=2) + "\n")
    print(json.dumps({"status": "verified", "transition": "inactive -> firing -> inactive"}), flush=True)


if __name__ == "__main__":
    main()
