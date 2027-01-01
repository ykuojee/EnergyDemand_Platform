"""Poll committed inputs and deliver verified Delta snapshots to PostgreSQL.

This local worker processes bounded snapshots sequentially. A frozen listing of
batch manifests and stream commits keeps a cycle consistent while ingestion
continues. It uses the existing single-writer guards, not distributed fencing.
"""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from minio import Minio

from energy.ingestion.backfill import atomic_write
from energy.processing.reconcile_worker import input_fingerprint

PREFIXES = ("atl/manifests/", "structured/commits/")
ROOT = Path(__file__).resolve().parents[3]


class FrozenInputs:
    """Freeze committed key listings; referenced objects remain immutable."""

    def __init__(self, client):
        self.client = client
        self.listings = {
            prefix: tuple(sorted(
                (obj for obj in client.list_objects("bronze", prefix=prefix, recursive=True)
                 if obj.object_name.endswith(".json")), key=lambda obj: obj.object_name))
            for prefix in PREFIXES
        }

    def list_objects(self, bucket, prefix="", recursive=False, **kwargs):
        if bucket == "bronze" and prefix in self.listings:
            return iter(self.listings[prefix])
        return self.client.list_objects(bucket, prefix=prefix, recursive=recursive, **kwargs)

    def __getattr__(self, name):
        return getattr(self.client, name)


def pipeline_fingerprint(view):
    digest = hashlib.sha256(input_fingerprint(view).encode())
    for name in ("delta_worker.py", "delta_bronze.py", "delta_bronze_silver.py",
                 "delta_chain_gold.py", "delta_gold.py", "delta_publication.py",
                 "delta_silver.py", "gold.py", "gx_quality.py"):
        digest.update(Path(__file__).with_name(name).read_bytes())
    digest.update((ROOT / "src/energy/warehouse/delta_loader.py").read_bytes())
    digest.update((ROOT / "src/energy/warehouse/loader.py").read_bytes())
    return digest.hexdigest()


def load_state(path):
    try:
        value = json.loads(path.read_text())
        return value if isinstance(value, dict) else {}
    except (OSError, ValueError):
        return {}


def run_once(client, state_path, process, is_current):
    """Never advance the durable checkpoint before successful delivery."""
    view = FrozenInputs(client)
    fingerprint = pipeline_fingerprint(view)
    previous = load_state(state_path)
    if previous.get("fingerprint") == fingerprint and is_current(previous):
        return {"status": "unchanged", "silver_run_id": previous["silver_run_id"],
                "warehouse_run_id": previous["warehouse_run_id"]}
    result = process(view)
    if result.get("status") != "success" or not all(
            isinstance(result.get(key), str) and result[key]
            for key in ("bronze_snapshot_id", "reference_snapshot_id", "silver_run_id",
                        "gold_prefix", "warehouse_run_id")):
        raise ValueError("pipeline did not return a verified delivery")
    checkpoint = {**result, "fingerprint": fingerprint,
                  "completed_at_utc": datetime.now(timezone.utc).isoformat()}
    atomic_write(state_path, (json.dumps(checkpoint, sort_keys=True) + "\n").encode())
    return checkpoint


def connect_database():
    import psycopg
    return psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"),
                          port=int(os.getenv("POSTGRES_PORT", "15432")),
                          dbname=os.getenv("POSTGRES_DB", "energy"),
                          user=os.getenv("POSTGRES_USER", "energy_local"),
                          password=os.getenv("POSTGRES_PASSWORD", "local_only_change_me"),
                          autocommit=True, connect_timeout=5)


def delivery_is_current(client, state):
    """Check manifests and latest successful managed load, not every fact."""
    from energy.processing.snapshot import read_object
    if not all(state.get(k) for k in ("silver_run_id", "gold_prefix", "warehouse_run_id")):
        return False
    silver = json.loads(read_object(client, "delta-lake",
                                    f"silver/from-bronze/{state['silver_run_id']}/manifest.json"))
    gold = json.loads(read_object(client, "delta-lake",
                                  state["gold_prefix"].removeprefix("s3a://delta-lake/") + "manifest.json"))
    if not (silver.get("great_expectations", {}).get("success") is True
            and silver.get("run_id") == state["silver_run_id"]
            and gold.get("silver_run_id") == state["silver_run_id"]):
        return False
    with connect_database() as conn:
        row = conn.execute("SELECT run_id FROM pipeline_runs WHERE pipeline=%s AND status='success' "
                           "ORDER BY ended_at_utc DESC, run_id DESC LIMIT 1",
                           ("silver_to_warehouse",)).fetchone()
        count = conn.execute("SELECT count(*) FROM fact_demand WHERE dataset_id=%s", ("ATL",)).fetchone()[0]
    return row is not None and row[0] == state["warehouse_run_id"] and count == state["silver_rows"]


def deliver(view, spark, workdir):
    from energy.processing.delta_bronze import publish_delta_bronze
    from energy.processing.delta_bronze_silver import publish_silver
    from energy.processing.delta_chain_gold import publish_gold
    from energy.processing.snapshot import build_snapshot
    from energy.warehouse.delta_loader import load_delta
    try:
        bronze = publish_delta_bronze(view, spark)
        reference = build_snapshot(view, spark, workdir, include_stream=True)
        silver = publish_silver(view, spark, bronze["snapshot_id"])
        gold = publish_gold(view, spark, silver["run_id"], reference["snapshot_id"])
        with connect_database() as conn:
            warehouse = load_delta(view, spark, conn, silver["run_id"], gold["prefix"])
        return {"status": warehouse["status"], "bronze_snapshot_id": bronze["snapshot_id"],
                "reference_snapshot_id": reference["snapshot_id"], "silver_run_id": silver["run_id"],
                "silver_rows": silver["silver_rows"], "quarantine_rows": silver["quarantine_rows"],
                "great_expectations": silver["great_expectations"], "gold_prefix": gold["prefix"],
                "gold_counts": gold["counts"], "warehouse_run_id": warehouse["run_id"]}
    finally:
        spark.catalog.clearCache()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--interval", type=int, default=60)
    parser.add_argument("--state", type=Path, default=ROOT / "data/checkpoints/delta-worker/state.json")
    parser.add_argument("--workdir", type=Path, default=ROOT / "data/delta-worker")
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--max-cycles", type=int, help="stop after this many attempts")
    args = parser.parse_args()
    if args.interval < 1 or (args.max_cycles is not None and args.max_cycles < 1):
        parser.error("interval and max-cycles must be positive")
    from energy.processing.delta_lock import delta_writer_lock
    from energy.processing.delta_silver import create_delta_spark
    endpoint = os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://")
    access, secret = os.getenv("MINIO_ROOT_USER", "energy_local"), os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me")
    client = Minio(endpoint, access_key=access, secret_key=secret, secure=False)
    lock_dir = ROOT / "data/locks"
    lock_dir.mkdir(parents=True, exist_ok=True)
    with (lock_dir / "delta-worker.lock").open("w") as worker_lock:
        fcntl.flock(worker_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        spark = create_delta_spark(endpoint, access, secret, "energy-delta-worker")
        attempts = 0
        try:
            while True:
                attempts += 1
                try:
                    with delta_writer_lock(), (lock_dir / "silver.lock").open("w") as silver_lock:
                        fcntl.flock(silver_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        result = run_once(client, args.state,
                                          lambda view: deliver(view, spark, args.workdir),
                                          lambda state: delivery_is_current(client, state))
                    print(json.dumps(result), flush=True)
                except Exception as exc:
                    print(json.dumps({"status": "failed", "error_type": type(exc).__name__}), flush=True)
                    if args.once:
                        raise SystemExit(1) from None
                if args.once or (args.max_cycles and attempts >= args.max_cycles):
                    break
                time.sleep(args.interval)
        except KeyboardInterrupt:
            print(json.dumps({"status": "stopped"}), flush=True)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
