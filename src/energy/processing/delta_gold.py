"""Publish a separately verified Gold Delta pilot from a Silver Delta table."""
import argparse
import hashlib
import json
import os
import tempfile
from pathlib import Path

from minio import Minio

import energy.processing.gold as gold
from energy.ingestion.bronze import put_immutable
from energy.processing.delta_silver import create_delta_spark
from energy.processing.delta_lock import delta_writer_lock
from energy.processing.publish_gold import fetch_silver


def require_equal(left, right, message):
    columns = left.columns
    if (set(columns) != set(right.columns) or left.count() != right.count()
            or left.select(columns).exceptAll(right.select(columns)).limit(1).count()
            or right.select(columns).exceptAll(left.select(columns)).limit(1).count()):
        raise ValueError(message)


def publish_delta_gold(client, spark, snapshot_id, workdir, bucket="delta-lake"):
    if not client.bucket_exists(bucket):
        raise ValueError("Delta bucket does not exist")
    transform_hash = hashlib.sha256(Path(gold.__file__).read_bytes() + Path(__file__).read_bytes()).hexdigest()
    workdir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="delta-gold-", dir=workdir) as tmp:
        source_dir = Path(tmp) / "silver"
        _, manifest = fetch_silver(client, snapshot_id, source_dir)
        if manifest.get("great_expectations", {}).get("success") is not True:
            raise ValueError("source snapshot lacks successful Great Expectations validation")
        verified = spark.read.parquet(str(source_dir)).cache()
        delta = spark.read.format("delta").load(f"s3a://{bucket}/silver/atl/{snapshot_id}")
        if delta.filter(delta.source_snapshot_id != snapshot_id).limit(1).count() or delta.filter(delta.source_snapshot_id.isNull()).limit(1).count():
            raise ValueError("Delta Silver contains unexpected snapshot provenance")
        delta = delta.drop("source_snapshot_id").cache()
        gold.validate_silver(verified)
        gold.validate_silver(delta)
        if verified.count() != manifest["latest_rows"]:
            raise ValueError("Silver source row count mismatch")
        require_equal(verified, delta, "Silver Delta differs from verified source")
        prefix = f"gold/atl/{snapshot_id}/{transform_hash}/"
        if any(client.list_objects(bucket, prefix=prefix, recursive=True)):
            raise ValueError("Gold destination already contains objects; inspect before retrying")
        expected = gold.aggregate_gold(verified)
        actual = gold.aggregate_gold(delta)
        counts = {}
        for name, expected_frame, actual_frame in zip(("hourly", "daily", "weekly"), expected, actual):
            path = f"s3a://{bucket}/{prefix}{name}"
            actual_frame.write.format("delta").mode("errorifexists").save(path)
            restored = spark.read.format("delta").load(path)
            require_equal(expected_frame, restored, f"Gold {name} differs from verified source")
            counts[name] = restored.count()
        result = {"status": "stored_and_verified", "source_snapshot_id": snapshot_id,
                  "transform_sha256": transform_hash, "counts": counts, "prefix": f"s3a://{bucket}/{prefix}"}
        put_immutable(client, bucket, prefix + "manifest.json", (json.dumps(result, indent=2, sort_keys=True) + "\n").encode())
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--workdir", type=Path, default=Path("data/delta-work"))
    args = parser.parse_args()
    endpoint = os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://")
    access = os.getenv("MINIO_ROOT_USER", "energy_local")
    secret = os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me")
    client = Minio(endpoint, access_key=access, secret_key=secret, secure=False)
    with delta_writer_lock():
        spark = create_delta_spark(endpoint, access, secret, "energy-delta-gold-pilot")
        try:
            print(json.dumps(publish_delta_gold(client, spark, args.snapshot, args.workdir)))
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
