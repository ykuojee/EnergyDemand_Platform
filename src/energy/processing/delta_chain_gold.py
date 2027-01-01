"""Publish Gold Delta from a Bronze-derived Silver run and verify its lineage."""
import argparse
import hashlib
import json
import os
import re
import tempfile
from pathlib import Path

from minio import Minio

import energy.processing.gold as gold
from energy.ingestion.bronze import put_immutable
from energy.processing.delta_gold import require_equal
from energy.processing.delta_lock import delta_writer_lock
from energy.processing.delta_publication import write_or_verify_table
from energy.processing.delta_silver import create_delta_spark
from energy.processing.publish_gold import fetch_silver
from energy.processing.snapshot import read_object


def publish_gold(client, spark, run_id, reference_id, bucket="delta-lake"):
    if not all(re.fullmatch(r"[0-9a-f]{64}", x) for x in (run_id, reference_id)):
        raise ValueError("run and reference ids must be SHA-256 hex digests")
    prefix = f"silver/from-bronze/{run_id}/"
    silver_manifest = json.loads(read_object(client, bucket, prefix + "manifest.json"))
    if (silver_manifest.get("run_id") != run_id or silver_manifest.get("status") != "stored_and_verified"
            or silver_manifest.get("great_expectations", {}).get("success") is not True):
        raise ValueError("Silver Delta manifest is invalid or not quality-approved")
    transform_hash = hashlib.sha256(Path(__file__).read_bytes() + Path(gold.__file__).read_bytes()).hexdigest()
    gold_prefix = f"gold/from-bronze/{run_id}/{transform_hash}/"
    with tempfile.TemporaryDirectory(prefix="delta-chain-gold-") as folder:
        _, reference = fetch_silver(client, reference_id, Path(folder))
        expected = spark.read.parquet(folder).cache()
        actual = spark.read.format("delta").load(f"s3a://{bucket}/{prefix}table").cache()
        gold.validate_silver(actual)
        if expected.count() != reference["latest_rows"] or actual.count() != silver_manifest["silver_rows"]:
            raise ValueError("Silver count differs from manifest")
        require_equal(expected, actual, "Silver Delta differs from verified reference")
        expected_aggregates = gold.aggregate_gold(expected)
        actual_aggregates = gold.aggregate_gold(actual)
        counts, reused = {}, []
        for name, check, data in zip(("hourly", "daily", "weekly"), expected_aggregates, actual_aggregates):
            path = f"s3a://{bucket}/{gold_prefix}{name}"
            reused.append(write_or_verify_table(client, spark, bucket, gold_prefix + name, data, f"Gold {name}"))
            restored = spark.read.format("delta").load(path)
            require_equal(check, restored, f"Gold {name} differs from verified reference")
            counts[name] = restored.count()
        result = {"status": "stored_and_verified", "silver_run_id": run_id,
                  "bronze_snapshot_id": silver_manifest["bronze_snapshot_id"], "reference_snapshot_id": reference_id,
                  "transform_sha256": transform_hash, "counts": counts, "prefix": f"s3a://{bucket}/{gold_prefix}"}
        put_immutable(client, bucket, gold_prefix + "manifest.json", (json.dumps(result, sort_keys=True, indent=2) + "\n").encode())
        return {**result, "status": "existing_verified" if all(reused) else "stored_and_verified"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver-run", required=True)
    parser.add_argument("--reference", required=True)
    args = parser.parse_args()
    endpoint = os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://")
    access = os.getenv("MINIO_ROOT_USER", "energy_local")
    secret = os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me")
    client = Minio(endpoint, access_key=access, secret_key=secret, secure=False)
    with delta_writer_lock():
        spark = create_delta_spark(endpoint, access, secret, "energy-chain-gold")
        try:
            print(json.dumps(publish_gold(client, spark, args.silver_run, args.reference)))
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
