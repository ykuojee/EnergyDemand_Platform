"""Compare Silver produced from Bronze Delta to a verified legacy snapshot."""
import argparse
import json
import os
import re
import tempfile
from pathlib import Path

from minio import Minio

from energy.processing.delta_gold import require_equal
from energy.processing.delta_silver import create_delta_spark
from energy.processing.publish_gold import fetch_silver
from energy.processing.snapshot import read_object


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", required=True)
    parser.add_argument("--reference", required=True)
    args = parser.parse_args()
    if not all(re.fullmatch(r"[0-9a-f]{64}", x) for x in (args.run, args.reference)):
        parser.error("run and reference must be SHA-256 hex digests")
    endpoint = os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://")
    access = os.getenv("MINIO_ROOT_USER", "energy_local")
    secret = os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me")
    client = Minio(endpoint, access_key=access, secret_key=secret, secure=False)
    prefix = f"silver/from-bronze/{args.run}/"
    manifest = json.loads(read_object(client, "delta-lake", prefix + "manifest.json"))
    if manifest.get("run_id") != args.run or manifest.get("great_expectations", {}).get("success") is not True:
        raise ValueError("Silver Delta manifest is invalid or not quality-approved")
    spark = create_delta_spark(endpoint, access, secret, "compare-silver-paths")
    try:
        with tempfile.TemporaryDirectory(prefix="compare-silver-") as folder:
            _, reference = fetch_silver(client, args.reference, Path(folder))
            expected = spark.read.parquet(folder)
            actual = spark.read.format("delta").load("s3a://delta-lake/" + prefix + "table")
            if expected.count() != reference["latest_rows"] or actual.count() != manifest["silver_rows"]:
                raise ValueError("Silver row count differs from manifest")
            require_equal(expected, actual, "Silver Delta and reference differ")
            print(json.dumps({"status": "verified", "rows": actual.count(), "run_id": args.run, "reference": args.reference}))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
