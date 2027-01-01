"""Materialize a verified Silver snapshot as immutable Gold Parquet."""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import sys
import tempfile
from pathlib import Path

from minio import Minio
from minio.error import S3Error
from pyspark.sql import SparkSession

import energy.processing.gold as gold_module
from energy.ingestion.bronze import put_immutable
from energy.processing.snapshot import read_object


def fetch_silver(client, snapshot_id, destination: Path):
    if len(snapshot_id) != 64 or any(c not in "0123456789abcdef" for c in snapshot_id):
        raise ValueError("snapshot_id must be a SHA-256 digest")
    prefix = f"atl/snapshots/{snapshot_id}/"
    manifest_bytes = read_object(client, "silver", prefix + "manifest.json")
    manifest = json.loads(manifest_bytes)
    if manifest.get("snapshot_id") != snapshot_id or manifest.get("contract") != "atl-v1":
        raise ValueError("unexpected Silver manifest")
    for item in manifest["objects"]:
        if item["bucket"] not in ("silver", "quarantine") or not item["key"].startswith(prefix):
            raise ValueError("unexpected Silver object location")
        data = read_object(client, item["bucket"], item["key"])
        if len(data) != item["size"] or hashlib.sha256(data).hexdigest() != item["sha256"]:
            raise ValueError("Silver object checksum mismatch")
        if item["bucket"] == "silver":
            relative = Path(item["key"].removeprefix(prefix))
            if relative.is_absolute() or ".." in relative.parts:
                raise ValueError("unsafe Silver object path")
            target = destination / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
    return manifest_bytes, manifest


def publish_gold(client, spark, snapshot_id, workdir: Path):
    if not client.bucket_exists("gold"):
        client.make_bucket("gold")
    workdir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="gold-", dir=workdir) as folder:
        root = Path(folder)
        manifest_bytes, silver = fetch_silver(client, snapshot_id, root / "silver")
        transform_hash = hashlib.sha256(Path(gold_module.__file__).read_bytes() + Path(__file__).read_bytes()).hexdigest()
        gold_id = hashlib.sha256(manifest_bytes + transform_hash.encode()).hexdigest()
        prefix = f"atl/snapshots/{gold_id}/"
        try:
            previous = json.loads(read_object(client, "gold", prefix + "manifest.json"))
            for item in previous["objects"]:
                content = read_object(client, "gold", item["key"])
                if len(content) != item["size"] or hashlib.sha256(content).hexdigest() != item["sha256"]:
                    raise ValueError("Gold object checksum mismatch")
            return {**previous, "status": "existing"}
        except S3Error as exc:
            if exc.code not in {"NoSuchKey", "NoSuchObject"}:
                raise
        frame = spark.read.parquet(str(root / "silver"))
        gold_module.validate_silver(frame)
        if frame.count() != silver["latest_rows"]:
            raise ValueError("Silver row count mismatch")
        hourly, daily, weekly = gold_module.aggregate_gold(frame)
        counts = {}
        uploaded = []
        for name, data in (("hourly", hourly), ("daily", daily), ("weekly", weekly)):
            counts[name] = data.count()
            data.coalesce(2).write.mode("error").parquet(str(root / name))
            for path in sorted((root / name).glob("*.parquet")):
                content = path.read_bytes()
                key = prefix + name + "/" + path.name
                put_immutable(client, "gold", key, content)
                uploaded.append({"key": key, "sha256": hashlib.sha256(content).hexdigest(), "size": len(content)})
        result = {"gold_id": gold_id, "silver_snapshot_id": snapshot_id, "contract": "gold-atl-v1", "transform_sha256": transform_hash, "counts": counts, "objects": uploaded}
        put_immutable(client, "gold", prefix + "manifest.json", (json.dumps(result, sort_keys=True, indent=2) + "\n").encode())
        return {**result, "status": "stored"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--workdir", type=Path, default=Path("data/gold-work"))
    args = parser.parse_args()
    lock_path = Path(__file__).resolve().parents[3] / "data" / "locks" / "gold.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    client = Minio(os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://"), access_key=os.getenv("MINIO_ROOT_USER", "energy_local"), secret_key=os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me"), secure=False)
    with lock_path.open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        spark = (SparkSession.builder.master("local[2]").appName("energy-gold")
                 .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
                 .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        try:
            print(json.dumps(publish_gold(client, spark, args.snapshot, args.workdir)))
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
