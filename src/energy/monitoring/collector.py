"""Periodically append bounded network observations with an insert-only role."""
import json
import os
import time
from datetime import datetime, timezone

import psycopg

from energy.monitoring.probes import collect


def record(conn, rows, observed_at):
    with conn.cursor() as cur:
        cur.executemany("INSERT INTO service_probe_samples (observed_at_utc, service, probe_type, state, detail) VALUES (%s, %s, %s, %s, %s)",
                        [(observed_at, *row) for row in rows])


def main():
    interval = int(os.getenv("MONITOR_INTERVAL_SECONDS", "30"))
    if not 10 <= interval <= 60:
        raise ValueError("monitor interval must be between 10 and 60 seconds")
    while True:
        start = time.monotonic()
        try:
            rows = collect()
            with psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("POSTGRES_PORT", "15432")),
                                 dbname=os.getenv("POSTGRES_DB", "energy"), user=os.getenv("ENERGY_MONITOR_USER", "energy_monitor"),
                                 password=os.getenv("ENERGY_MONITOR_PASSWORD", "energy_monitor_local"), connect_timeout=3) as conn:
                record(conn, rows, datetime.now(timezone.utc))
            print(json.dumps({"status": "recorded", "probes": len(rows)}), flush=True)
        except (psycopg.Error, OSError):
            # No secrets, response bodies or exception strings in logs.
            print(json.dumps({"status": "collector_error", "type": "database_or_network"}), flush=True)
        time.sleep(max(0, interval - (time.monotonic() - start)))


if __name__ == "__main__":
    main()
