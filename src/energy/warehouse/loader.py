"""Transactionally load canonical, real Silver records into PostgreSQL."""
from __future__ import annotations

import argparse
import json
import math
import os
import re
import sys
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg
from minio import Minio
from pyspark.sql import SparkSession, functions as F

from energy.processing.gold import validate_silver
from energy.processing.publish_gold import fetch_silver

LONDON = ZoneInfo("Europe/London")

UPSERT_DEMAND = """
INSERT INTO fact_demand(dataset_id, event_time_utc, date_key, time_key, source_key,
                        demand_mw, publish_time_utc, ingested_at_utc, payload_hash, quality_status, is_simulated)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'valid', false)
ON CONFLICT (dataset_id, event_time_utc) DO UPDATE SET
  date_key = EXCLUDED.date_key, time_key = EXCLUDED.time_key, source_key = EXCLUDED.source_key,
  demand_mw = EXCLUDED.demand_mw, publish_time_utc = EXCLUDED.publish_time_utc,
  ingested_at_utc = EXCLUDED.ingested_at_utc, payload_hash = EXCLUDED.payload_hash
WHERE (COALESCE(EXCLUDED.publish_time_utc, '-infinity'::timestamptz), EXCLUDED.payload_hash COLLATE "C")
    > (COALESCE(fact_demand.publish_time_utc, '-infinity'::timestamptz), fact_demand.payload_hash COLLATE "C")
"""


def parse_utc(value, *, nullable=False):
    if value is None and nullable:
        return None
    if not isinstance(value, str):
        raise ValueError("timestamp must be an ISO string")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise ValueError("invalid timestamp") from None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("timestamp must include a timezone")
    return parsed.astimezone(timezone.utc)


def prepare_record(record):
    if record.get("dataset_id") != "ATL" or record.get("source") != "rest" or record.get("is_simulated") is not False:
        raise ValueError("only real ATL REST records are supported")
    timestamp = parse_utc(record.get("event_time_utc"))
    if timestamp.minute not in (0, 30) or timestamp.second or timestamp.microsecond:
        raise ValueError("event time must be on the half-hour grid")
    demand = record.get("demand_mw")
    if isinstance(demand, bool) or not isinstance(demand, (int, float)) or not math.isfinite(demand) or demand < 0:
        raise ValueError("invalid demand")
    digest = record.get("payload_hash")
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ValueError("invalid payload hash")
    local = timestamp.astimezone(LONDON)
    return {"event": timestamp, "publish": parse_utc(record.get("publish_time_utc"), nullable=True),
            "ingested": parse_utc(record.get("ingested_at_utc")), "demand": float(demand), "hash": digest,
            "date": local.date(), "date_key": int(local.strftime("%Y%m%d")),
            "weekday": local.isoweekday(), "time_key": local.hour * 100 + local.minute,
            "hour": local.hour, "minute": local.minute}


def load_records(conn, records, *, run_id=None, verify_before_commit=None):
    """All dimensions and facts commit together; stale revisions cannot win."""
    run_id = run_id or uuid.uuid4().hex
    start = datetime.now(timezone.utc)
    try:
        prepared = [prepare_record(record) for record in records]
        if not prepared:
            raise ValueError("no records to load")
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute("INSERT INTO pipeline_runs(run_id, pipeline, started_at_utc, status) VALUES (%s, %s, %s, 'running')", (run_id, "silver_to_warehouse", start))
                cur.execute("INSERT INTO dim_source(name) VALUES ('rest') ON CONFLICT (name) DO NOTHING")
                cur.execute("SELECT source_key FROM dim_source WHERE name = %s", ("rest",))
                source_key = cur.fetchone()[0]
                dates = {(r["date_key"], r["date"], r["date"].year, r["date"].month, r["weekday"], r["weekday"] >= 6) for r in prepared}
                times = {(r["time_key"], r["hour"], r["minute"]) for r in prepared}
                cur.executemany("INSERT INTO dim_date(date_key, date, year, month, weekday, is_weekend) VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (date_key) DO NOTHING", sorted(dates))
                cur.executemany("INSERT INTO dim_time(time_key, hour, minute) VALUES (%s,%s,%s) ON CONFLICT (time_key) DO NOTHING", sorted(times))
                values = [("ATL", r["event"], r["date_key"], r["time_key"], source_key, r["demand"], r["publish"], r["ingested"], r["hash"]) for r in prepared]
                cur.executemany(UPSERT_DEMAND, values)
                if verify_before_commit is not None:
                    verify_before_commit(cur, prepared)
                cur.execute("UPDATE pipeline_runs SET status = 'success', ended_at_utc = %s, row_count = %s WHERE run_id = %s", (datetime.now(timezone.utc), len(prepared), run_id))
    except Exception as exc:
        # Keep a secret-free failure record in a separate transaction. Failure
        # reporting must never hide the original exception or commit partial facts.
        try:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute("INSERT INTO pipeline_runs(run_id, pipeline, started_at_utc, ended_at_utc, status, error_type) VALUES (%s,%s,%s,%s,'failed',%s) ON CONFLICT (run_id) DO NOTHING", (run_id, "silver_to_warehouse", start, datetime.now(timezone.utc), type(exc).__name__))
        except Exception:
            pass
        raise
    return {"run_id": run_id, "input_rows": len(prepared), "status": "success"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--workdir", type=Path, default=Path("data/warehouse-work"))
    args = parser.parse_args()
    args.workdir.mkdir(parents=True, exist_ok=True)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    client = Minio(os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://"), access_key=os.getenv("MINIO_ROOT_USER", "energy_local"), secret_key=os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me"), secure=False)
    spark = (SparkSession.builder.master("local[2]").appName("energy-warehouse-load")
             .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        with tempfile.TemporaryDirectory(prefix="warehouse-", dir=args.workdir) as folder:
            root = Path(folder)
            _, manifest = fetch_silver(client, args.snapshot, root)
            frame = spark.read.parquet(str(root))
            validate_silver(frame)
            if frame.count() != manifest["latest_rows"]:
                raise ValueError("Silver row count mismatch")
            selected = frame.select("dataset_id", "demand_mw", "source", "is_simulated", "payload_hash",
                *[F.date_format(name, "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias(name) for name in ("event_time_utc", "publish_time_utc", "ingested_at_utc")])
            records = [json.loads(row) for row in selected.toJSON().collect()]
            with psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("POSTGRES_PORT", "15432")), dbname=os.getenv("POSTGRES_DB", "energy"), user=os.getenv("POSTGRES_USER", "energy_local"), password=os.getenv("POSTGRES_PASSWORD", "local_only_change_me")) as conn:
                print(json.dumps({**load_records(conn, records), "snapshot_id": args.snapshot}))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
