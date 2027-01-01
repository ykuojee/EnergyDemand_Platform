"""Opt-in test using a disposable loopback server and temporary DB tables."""
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
from threading import Thread

import psycopg
import pytest

from energy.monitoring.collector import record
from energy.monitoring.probes import http_probe

pytestmark = pytest.mark.skipif(os.getenv("RUN_POSTGRES_TEST") != "1", reason="requires local PostgreSQL and loopback")


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, *args):
        pass


class Server(HTTPServer):
    allow_reuse_address = True


def connect():
    return psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("POSTGRES_PORT", "15432")),
                           dbname=os.getenv("POSTGRES_DB", "energy"), user=os.getenv("POSTGRES_USER", "energy_local"),
                           password=os.getenv("POSTGRES_PASSWORD", "local_only_change_me"))


def create_temp_table(conn):
    conn.execute("CREATE TEMP TABLE service_probe_samples (observed_at_utc timestamptz, service text, probe_type text, state text, detail text) ON COMMIT DROP")


def test_probe_interruption_and_recovery_with_transaction_rollback():
    server = Server(("127.0.0.1", 0), Handler)
    address = server.server_address
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        url = f"http://127.0.0.1:{address[1]}/health"
        initial = http_probe("api_ready", url, timeout=1)[0]
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
        stopped = http_probe("api_ready", url, timeout=1)[0]
        server = Server(address, Handler)
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        recovered = http_probe("api_ready", url, timeout=1)[0]
        assert [r[2] for r in (initial, stopped, recovered)] == ["reachable", "unreachable", "reachable"]
        with connect() as conn:
            create_temp_table(conn)
            record(conn, [initial, stopped, recovered], datetime.now(timezone.utc))
            states = [row[0] for row in conn.execute("SELECT state FROM service_probe_samples ORDER BY ctid")]
            assert states == ["reachable", "unreachable", "reachable"]
            conn.rollback()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def test_dashboard_marks_missing_stale_and_future_samples_unknown():
    dashboard = json.loads((Path(__file__).resolve().parents[2] / "infra/grafana/dashboards/energy-services.json").read_text())
    query = dashboard["panels"][0]["targets"][0]["rawSql"]
    with connect() as conn:
        create_temp_table(conn)
        now = datetime.now(timezone.utc)
        record(conn, [("api_ready", "http", "reachable", "old"), ("kafka_tcp", "tcp", "reachable", "fresh"),
                      ("nifi_tcp", "tcp", "reachable", "future")], now)
        conn.execute("UPDATE service_probe_samples SET observed_at_utc = %s WHERE service = %s", (now - timedelta(seconds=100), "api_ready"))
        conn.execute("UPDATE service_probe_samples SET observed_at_utc = %s WHERE service = %s", (now + timedelta(seconds=30), "nifi_tcp"))
        observed = {row[0]: row[2] for row in conn.execute(query)}
        assert observed["api_ready"] == "unknown"
        assert observed["kafka_tcp"] == "reachable"
        assert observed["nifi_tcp"] == "unknown"
        assert observed["spark_streaming"] == "unknown"
        conn.rollback()
