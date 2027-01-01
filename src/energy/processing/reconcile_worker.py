"""Watch committed inputs and build Silver snapshots only when they change."""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import sys
import time
from pathlib import Path

from minio import Minio
from minio.error import S3Error
from pyspark.sql import SparkSession

import energy.processing.atl as atl_module
import energy.processing.snapshot as snapshot_module
from energy.ingestion.backfill import atomic_write


def input_fingerprint(client):
    """Hash committed inputs and transformation code, not object-list order."""
    digest = hashlib.sha256()
    for module in (atl_module, snapshot_module):
        digest.update(Path(module.__file__).read_bytes())
    for prefix in ("atl/manifests/", "structured/commits/"):
        names = sorted(obj.object_name for obj in client.list_objects("bronze", prefix=prefix, recursive=True) if obj.object_name.endswith(".json"))
        for key in names:
            body = snapshot_module.read_object(client, "bronze", key)
            if prefix == "structured/commits/":
                marker = json.loads(body)
                if not isinstance(marker, dict) or not isinstance(marker.get("real_objects"), list):
                    raise ValueError("invalid stream commit")
                # Replay-only or empty batches do not affect real Silver data.
                if not marker["real_objects"]:
                    continue
            digest.update(key.encode() + b"\0" + hashlib.sha256(body).digest())
    return digest.hexdigest()


def reconcile_once(client, spark, workdir: Path, state_path: Path, lock_path: Path):
    """Persist progress only after the snapshot has committed successfully."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fingerprint = input_fingerprint(client)
        if state_path.exists():
            try:
                state = json.loads(state_path.read_text())
                if isinstance(state, dict) and state.get("fingerprint") == fingerprint and isinstance(state.get("snapshot_id"), str):
                    try:
                        manifest = json.loads(snapshot_module.read_object(client, "silver", f"atl/snapshots/{state['snapshot_id']}/manifest.json"))
                        if isinstance(manifest, dict) and manifest.get("snapshot_id") == state["snapshot_id"]:
                            return {"status": "unchanged", "snapshot_id": state["snapshot_id"]}
                    except S3Error as exc:
                        if exc.code not in {"NoSuchKey", "NoSuchObject"}:
                            raise
            except (OSError, ValueError, TypeError):
                pass
        snapshot = snapshot_module.build_snapshot(client, spark, workdir, include_stream=True)
        state = {"fingerprint": fingerprint, "snapshot_id": snapshot["snapshot_id"]}
        atomic_write(state_path, (json.dumps(state, sort_keys=True) + "\n").encode())
        return {"status": snapshot["status"], "snapshot_id": snapshot["snapshot_id"], "latest_rows": snapshot["latest_rows"], "stream_rows": snapshot["stream_rows"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--interval", type=int, default=60)
    parser.add_argument("--state", type=Path, default=Path("data/checkpoints/reconcile-worker/state.json"))
    parser.add_argument("--workdir", type=Path, default=Path("data/spark-work"))
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    if args.interval < 1:
        parser.error("interval must be positive")
    root = Path(__file__).resolve().parents[3]
    lock_path = root / "data" / "locks" / "silver.lock"
    worker_lock = root / "data" / "locks" / "reconcile-worker.lock"
    worker_lock.parent.mkdir(parents=True, exist_ok=True)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    client = Minio(os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://"), access_key=os.getenv("MINIO_ROOT_USER", "energy_local"), secret_key=os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me"), secure=False)
    with worker_lock.open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        spark = (SparkSession.builder.master("local[2]").appName("energy-reconcile-worker")
                 .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
                 .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        try:
            while True:
                try:
                    result = reconcile_once(client, spark, args.workdir, args.state, lock_path)
                    if args.once or result["status"] != "unchanged":
                        print(json.dumps(result), flush=True)
                except Exception as exc:
                    print(json.dumps({"status": "failed", "error_type": type(exc).__name__}), file=sys.stderr, flush=True)
                    if args.once:
                        raise SystemExit(1) from None
                if args.once:
                    break
                time.sleep(args.interval)
        except KeyboardInterrupt:
            print(json.dumps({"status": "stopped"}), flush=True)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
