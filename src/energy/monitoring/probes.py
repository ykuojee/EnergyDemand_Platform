"""Network probes report observations, not end-to-end component health."""
import json
import socket
from urllib.error import HTTPError, URLError
from urllib.request import urlopen


def tcp_probe(service, host, port, timeout=3):
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return (service, "tcp", "reachable", "TCP connection accepted")
    except OSError:
        return (service, "tcp", "unreachable", "TCP connection failed")


def http_probe(service, url, timeout=3):
    try:
        with urlopen(url, timeout=timeout) as response:
            status = response.status
            body = response.read(65536)
        if not 200 <= status < 300:
            return (service, "http", "unhealthy", f"HTTP {status}"), None
        return (service, "http", "reachable", f"HTTP {status}"), body
    except HTTPError as exc:
        return (service, "http", "unhealthy", f"HTTP {exc.code}"), None
    except (URLError, OSError, TimeoutError):
        return (service, "http", "unreachable", "HTTP connection failed"), None


def scheduler_probe(airflow_body):
    if airflow_body is None:
        return ("airflow_scheduler", "scheduler", "unknown", "Airflow health response unavailable")
    try:
        health = json.loads(airflow_body)
        status = health["scheduler"]["status"]
    except (ValueError, KeyError, TypeError):
        return ("airflow_scheduler", "scheduler", "unknown", "Scheduler status missing or invalid")
    if status == "healthy":
        return ("airflow_scheduler", "scheduler", "healthy", "Airflow reports scheduler healthy")
    if status == "unhealthy":
        return ("airflow_scheduler", "scheduler", "unhealthy", "Airflow reports scheduler unhealthy")
    return ("airflow_scheduler", "scheduler", "unknown", "Scheduler status not recognized")


def collect():
    rows = [tcp_probe("kafka_tcp", "kafka", 9092), tcp_probe("nifi_tcp", "nifi", 8443)]
    airflow, body = http_probe("airflow_web", "http://airflow:8080/health")
    rows.extend((airflow, scheduler_probe(body)))
    for service, url in (
        ("minio_ready", "http://minio:9000/minio/health/ready"),
        ("api_ready", "http://api:8000/ready"),
        ("mlflow_http", "http://mlflow:5000/health"),
        ("grafana_http", "http://grafana:3000/api/health"),
    ):
        rows.append(http_probe(service, url)[0])
    rows.append(("spark_streaming", "unsupported", "unknown", "No streaming process health endpoint configured"))
    return rows
