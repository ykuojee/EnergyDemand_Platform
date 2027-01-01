"""Cross-check a Gold snapshot against independently computed SQL daily KPIs."""
import argparse
import hashlib
import json
import math
import os
import sys
import tempfile
from pathlib import Path

import psycopg
from minio import Minio
from pyspark.sql import SparkSession

from energy.processing.snapshot import read_object


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("gold_id")
    args = parser.parse_args()
    if len(args.gold_id) != 64 or any(ch not in "0123456789abcdef" for ch in args.gold_id):
        parser.error("gold_id must be a SHA-256 digest")
    client = Minio(os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://"), access_key=os.getenv("MINIO_ROOT_USER", "energy_local"), secret_key=os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me"), secure=False)
    prefix = f"atl/snapshots/{args.gold_id}/"
    manifest = json.loads(read_object(client, "gold", prefix + "manifest.json"))
    if manifest.get("gold_id") != args.gold_id or manifest.get("contract") != "gold-atl-v1":
        raise ValueError("invalid Gold manifest")
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    spark = (SparkSession.builder.master("local[2]").appName("verify-gold-warehouse")
             .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        with tempfile.TemporaryDirectory(prefix="verify-gold-") as folder:
            root = Path(folder)
            for item in manifest["objects"]:
                if not item["key"].startswith(prefix) or ".." in Path(item["key"]).parts:
                    raise ValueError("invalid Gold object path")
                data = read_object(client, "gold", item["key"])
                if len(data) != item["size"] or hashlib.sha256(data).hexdigest() != item["sha256"]:
                    raise ValueError("Gold object checksum mismatch")
                relative = Path(item["key"].removeprefix(prefix))
                if relative.parts and relative.parts[0] == "daily":
                    target = root / relative.name
                    target.write_bytes(data)
            rows = spark.read.parquet(str(root)).select("dataset_id", "local_date", "observed_slots", "expected_slots", "mean_mw", "min_mw", "max_mw", "energy_mwh", "coverage").collect()
            observed = {(row.dataset_id, row.local_date): row for row in rows}
            if len(observed) != manifest["counts"]["daily"]:
                raise ValueError("Gold daily row count mismatch")
            with psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("POSTGRES_PORT", "15432")), dbname=os.getenv("POSTGRES_DB", "energy"), user=os.getenv("POSTGRES_USER", "energy_local"), password=os.getenv("POSTGRES_PASSWORD", "local_only_change_me")) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT dataset_id, local_date, observed_slots, expected_slots, mean_mw, min_mw, max_mw, energy_mwh, coverage FROM vw_daily_demand")
                    actual = cur.fetchall()
            if len(actual) != len(observed):
                raise ValueError("Gold and warehouse daily row counts differ")
            for row in actual:
                gold = observed.get((row[0], row[1]))
                if gold is None or (row[2], row[3]) != (gold.observed_slots, gold.expected_slots):
                    raise ValueError("Gold and warehouse coverage differ")
                if any(not math.isclose(float(a), float(b), rel_tol=1e-10, abs_tol=1e-8) for a, b in zip(row[4:], (gold.mean_mw, gold.min_mw, gold.max_mw, gold.energy_mwh, gold.coverage))):
                    raise ValueError("Gold and warehouse daily metrics differ")
            print(json.dumps({"gold_id": args.gold_id, "daily_rows": len(actual), "status": "verified"}))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
