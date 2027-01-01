"""Run a fresh-volume Docker smoke test without host Python dependencies.

The only host runtime dependencies are Python's standard library and Docker
Compose. Existing projects and their volumes are never removed or reset.
"""
from __future__ import annotations

import argparse
import ipaddress
import json
import os
import re
import socket
import subprocess
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
PORTS = {"POSTGRES_PORT": 15432, "MINIO_API_PORT": 19000, "MINIO_CONSOLE_PORT": 19001,
         "KAFKA_PORT": 19092, "ENERGY_API_PORT": 18081, "ENERGY_DASHBOARD_PORT": 18502,
         "GRAFANA_PORT": 13000, "MLFLOW_PORT": 15000, "NIFI_PORT": 18443, "AIRFLOW_PORT": 18080}


def validate_project(name):
    if not re.fullmatch(r"energy-clean-[a-z0-9][a-z0-9-]{0,40}", name):
        raise ValueError("project must start with energy-clean- and contain lowercase letters, digits or hyphens")
    return name


def last_json(output):
    for line in reversed(output.splitlines()):
        try:
            value = json.loads(line)
            if isinstance(value, dict):
                return value
        except ValueError:
            pass
    raise ValueError("command did not return a JSON object")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", default="energy-clean-" + datetime.now(timezone.utc).strftime("%Y%m%d") + "-" + uuid.uuid4().hex[:6])
    parser.add_argument("--port-offset", type=int, default=10000)
    parser.add_argument("--dns-server", type=ipaddress.ip_address,
                        help="optional DNS resolver for the isolated pipeline container")
    args = parser.parse_args()
    project = validate_project(args.project)
    if not 1 <= args.port_offset <= 20000:
        parser.error("port-offset must be between 1 and 20000")
    ports = {key: value + args.port_offset for key, value in PORTS.items()}
    if max(ports.values()) > 65535:
        parser.error("port exceeds TCP range")
    folder = ROOT / "data/clean-installs" / project
    folder.mkdir(parents=True, exist_ok=False)
    events = []
    env = dict(os.environ)
    # The selected example values are development defaults, never production credentials.
    for line in (ROOT / ".env.example").read_text().splitlines():
        if line.strip() and not line.lstrip().startswith("#"):
            key, value = line.split("=", 1)
            env[key] = value
    env.update({key: str(value) for key, value in ports.items()})
    env["ENERGY_PIPELINE_IMAGE"] = f"energy-pipeline:{project}"
    env["ENERGY_DASHBOARD_IMAGE"] = f"energy-dashboard:{project}"
    env['ENERGY_FRONTEND_IMAGE'] = f'energy-react:{project}'
    envfile = folder / "compose.env"
    envfile.write_text("\n".join(f"{key}={env[key]}" for key in (*PORTS, "ENERGY_PIPELINE_IMAGE", "ENERGY_DASHBOARD_IMAGE")) + "\n")
    compose = ["docker", "compose", "--project-name", project, "--env-file", str(envfile),
               "--file", str(ROOT / "docker-compose.yml"), "--profile", "core", "--profile", "tools",
               "--profile", "dashboard", "--profile", "monitoring"]
    if args.dns_server:
        override = folder / "pipeline-dns.json"
        override.write_text(json.dumps({"services": {"pipeline": {"dns": [str(args.dns_server)]}}}) + "\n")
        compose.extend(["--file", str(override)])
    def command(label, argv, timeout=1800):
        print(json.dumps({"step": label, "status": "started"}), flush=True)
        log_path = folder / (label + ".log")
        with log_path.open("w") as log:
            result = subprocess.run(argv, cwd=ROOT, env=env, text=True, stdout=log,
                                    stderr=subprocess.STDOUT, timeout=timeout)
        if result.returncode:
            raise RuntimeError(f"{label} failed with exit code {result.returncode}; inspect its log")
        print(json.dumps({"step": label, "status": "passed"}), flush=True)
        return log_path.read_text()
    def pipeline(label, *argv):
        return last_json(command(label, compose + ["run", "--rm", "--no-deps", "-T", "pipeline", *argv]))
    def save(label, result):
        events.append({"step": label, "result": result})
        (folder / "results.json").write_text(json.dumps({"project": project, "ports": ports, "events": events}, indent=2) + "\n")
    def get_json(path):
        with urlopen(f"http://127.0.0.1:{ports['ENERGY_API_PORT']}" + path, timeout=20) as response:
            return json.load(response)
    started = False
    try:
        for kind, suffix in (("container", ["ps", "-aq"]), ("volume", ["volume", "ls", "-q"]),
                             ("network", ["network", "ls", "-q"])):
            existing = command("guard_" + kind, ["docker", *suffix, "--filter", f"label=com.docker.compose.project={project}"])
            if existing.strip():
                raise ValueError("refusing an existing Compose project")
        for port in ports.values():
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", port))
        save("initial_isolation", {"containers": 0, "volumes": 0, "networks": 0})
        command("build", compose + ["build", "pipeline", "api"])
        started = True
        command("start_core", compose + ["up", "-d", "--wait", "postgres", "minio", "kafka"])
        before = pipeline("empty_storage", "-c", "import json,os;from minio import Minio;from energy.processing.delta_worker import connect_database; c=connect_database(); n=c.execute(\"SELECT count(*) FROM information_schema.tables WHERE table_schema='public'\").fetchone()[0];c.close();m=Minio(os.environ['MINIO_ENDPOINT'],access_key=os.environ['MINIO_ROOT_USER'],secret_key=os.environ['MINIO_ROOT_PASSWORD'],secure=False);print(json.dumps({'public_tables':n,'buckets':len(m.list_buckets())}))")
        if before != {"public_tables": 0, "buckets": 0}:
            raise ValueError("storage is not empty")
        save("empty_storage", before)
        init = pipeline("bootstrap", "-m", "energy.bootstrap")
        save("bootstrap", init)
        repeat = pipeline("bootstrap_repeat", "-m", "energy.bootstrap")
        if repeat["migrations"] or repeat["created_buckets"]:
            raise ValueError("bootstrap was not idempotent")
        save("bootstrap_repeat", repeat)
        command("start_interfaces", compose + ["up", "-d", "--wait", "api", "dashboard", "grafana", "service-monitor"])
        empty = get_json("/api/v1/demand/latest")
        if empty.get("data") is not None:
            raise ValueError("empty warehouse exposed an observation")
        save("empty_api", empty)
        save("batch", pipeline("batch", "-m", "energy.ingestion.backfill", "--start", "2025-01-01", "--end", "2025-01-03"))
        save("bronze", pipeline("bronze", "-m", "energy.ingestion.bronze"))
        stream = pipeline("poll_real", "-m", "energy.ingestion.stream", "--mode", "polling", "--once")
        if stream.get("published", 0) < 1:
            raise ValueError("no real polling records received")
        save("poll_real", stream)
        command("spark", compose + ["run", "--rm", "--no-deps", "-T", "--entrypoint", "spark-submit", "pipeline",
                "--conf", "spark.ui.enabled=false", "--conf", "spark.jars.ivy=/opt/energy/data/ivy-kafka",
                "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7",
                "src/energy/processing/structured_stream.py", "--available-now"])
        result = pipeline("delta_delivery", "-m", "energy.processing.delta_worker", "--once")
        if result.get("status") != "success" or result.get("great_expectations", {}).get("success") is not True:
            raise ValueError("Delta delivery or quality checks failed")
        save("delta_delivery", result)
        again = pipeline("delta_unchanged", "-m", "energy.processing.delta_worker", "--once")
        if again.get("status") != "unchanged" or again.get("warehouse_run_id") != result["warehouse_run_id"]:
            raise ValueError("repeat delivery did not reuse checkpoint")
        save("delta_unchanged", again)
        facts = pipeline("facts", "-c", "import json;from energy.processing.delta_worker import connect_database;c=connect_database();r=c.execute(\"SELECT count(*),count(DISTINCT(dataset_id,event_time_utc)) FROM fact_demand WHERE dataset_id='ATL'\").fetchone();c.close();print(json.dumps({'rows':r[0],'distinct_keys':r[1]}))")
        if facts["rows"] != result["silver_rows"] or facts["rows"] != facts["distinct_keys"]:
            raise ValueError("warehouse row count or uniqueness mismatch")
        save("facts", facts)
        latest = get_json("/api/v1/demand/latest")
        if latest.get("mode") != "real" or latest.get("data") is None:
            raise ValueError("API did not expose real data")
        save("api_latest", latest)
        frontend_base = f'http://127.0.0.1:{ports["ENERGY_DASHBOARD_PORT"]}'
        with urlopen(frontend_base + '/healthz', timeout=10) as response:
            frontend_health = json.load(response)
        with urlopen(frontend_base + '/', timeout=10) as response:
            html = response.read().decode()
        if frontend_health.get('service') != 'react-dashboard' or 'Gridline' not in html:
            raise ValueError('React dashboard is not available')
        with urlopen(frontend_base + '/api/v1/demand/latest', timeout=10) as response:
            proxied = json.load(response)
        if proxied.get('data') != latest.get('data'):
            raise ValueError('frontend proxy and API observation differ')
        save('react_dashboard', {'status':'verified','scope':'static_shell_health_and_api_proxy_only'})
        command("stop_for_persistence", compose + ["stop"])
        command("restart", compose + ["up", "-d", "--wait", "postgres", "minio", "kafka", "api", "dashboard", "grafana", "service-monitor"])
        restored = get_json("/api/v1/demand/latest")
        if restored.get("data") != latest["data"]:
            raise ValueError("API observation changed after restart without new collection")
        save("restart_persistence", {"status": "verified", "observation_preserved": True})
        save("complete", {"status": "verified", "scope": "fresh Docker volumes and container runtime on the existing host"})
        print(json.dumps({"status": "verified", "project": project, "results": str(folder / "results.json")}), flush=True)
    finally:
        if started:
            command("stop_final", compose + ["stop"], timeout=120)


if __name__ == "__main__":
    main()
