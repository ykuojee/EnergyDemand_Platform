"""Read a committed Silver snapshot back from MinIO and check its contract."""
import argparse
import hashlib
import json
import os
import sys
import tempfile
from pathlib import Path

from minio import Minio
from pyspark.sql import SparkSession, functions as F

from energy.processing.snapshot import read_object


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot_id")
    args = parser.parse_args()
    if len(args.snapshot_id) != 64 or any(ch not in "0123456789abcdef" for ch in args.snapshot_id):
        parser.error("snapshot_id must be a SHA-256 hex digest")
    client = Minio(os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://"), access_key=os.getenv("MINIO_ROOT_USER", "energy_local"), secret_key=os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me"), secure=False)
    prefix = f"atl/snapshots/{args.snapshot_id}/"
    manifest = json.loads(read_object(client, "silver", prefix + "manifest.json"))
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    spark = (SparkSession.builder.master("local[2]").appName("verify-silver")
             .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        with tempfile.TemporaryDirectory(prefix="energy-verify-") as temp:
            root = Path(temp)
            for item in manifest["objects"]:
                data = read_object(client, item["bucket"], item["key"])
                if len(data) != item["size"] or hashlib.sha256(data).hexdigest() != item["sha256"]:
                    raise ValueError("object checksum mismatch")
                if item["bucket"] == "silver":
                    key = item["key"]
                    if not key.startswith(prefix):
                        raise ValueError("unexpected object path")
                    relative = Path(key.removeprefix(prefix))
                    if relative.is_absolute() or ".." in relative.parts:
                        raise ValueError("invalid object path")
                    target = root / relative
                    target.parent.mkdir(parents=True, exist_ok=True)
                    target.write_bytes(data)
            frame = spark.read.parquet(str(root))
            required = {"dataset_id", "event_time_utc", "publish_time_utc", "ingested_at_utc", "settlement_date", "settlement_period", "demand_mw", "source", "payload_hash", "schema_version", "is_simulated"}
            if not required.issubset(frame.columns):
                raise ValueError("missing canonical columns")
            count = frame.count()
            duplicates = frame.groupBy("dataset_id", "event_time_utc").count().filter(F.col("count") > 1).count()
            if count != manifest["latest_rows"] or duplicates:
                raise ValueError("row count or business key check failed")
            print(json.dumps({"snapshot_id": args.snapshot_id, "rows": count, "duplicate_keys": duplicates, "invalid_rows": manifest["invalid_rows"], "gaps": manifest["gaps"], "status": "verified"}))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
