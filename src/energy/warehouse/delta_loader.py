"""Load a validated Delta chain to PostgreSQL without replacing newer facts."""
import argparse
import json
import os
import re

import psycopg
from minio import Minio
from pyspark.sql import functions as F

import energy.processing.gold as gold
from energy.processing.delta_gold import require_equal
from energy.processing.delta_lock import delta_writer_lock
from energy.processing.delta_silver import create_delta_spark
from energy.processing.snapshot import read_object
from energy.warehouse.loader import load_records


def verify_facts(cursor, prepared):
    """Abort transaction if the warehouse is not exactly the loaded snapshot."""
    expected = {row["event"]: (row["demand"], row["publish"], row["hash"]) for row in prepared}
    if len(expected) != len(prepared):
        raise ValueError("duplicate snapshot timestamps")
    cursor.execute("SELECT event_time_utc, demand_mw, publish_time_utc, payload_hash FROM fact_demand WHERE dataset_id = %s", ("ATL",))
    actual = {time: (demand, publish, digest) for time, demand, publish, digest in cursor.fetchall()}
    if actual != expected:
        raise ValueError("warehouse facts differ from the validated Delta snapshot")


def load_delta(client, spark, conn, silver_run, gold_prefix):
    if not re.fullmatch(r"[0-9a-f]{64}", silver_run):
        raise ValueError("invalid Silver run id")
    expected_prefix = rf"s3a://delta-lake/gold/from-bronze/{silver_run}/[0-9a-f]{{64}}/"
    if not re.fullmatch(expected_prefix, gold_prefix):
        raise ValueError("invalid Gold prefix")
    silver_prefix = f"silver/from-bronze/{silver_run}/"
    silver_manifest = json.loads(read_object(client, "delta-lake", silver_prefix + "manifest.json"))
    gold_key = gold_prefix.removeprefix("s3a://delta-lake/") + "manifest.json"
    gold_manifest = json.loads(read_object(client, "delta-lake", gold_key))
    if (silver_manifest.get("run_id") != silver_run or silver_manifest.get("status") != "stored_and_verified"
            or silver_manifest.get("great_expectations", {}).get("success") is not True
            or gold_manifest.get("status") != "stored_and_verified"
            or gold_manifest.get("silver_run_id") != silver_run
            or gold_manifest.get("bronze_snapshot_id") != silver_manifest.get("bronze_snapshot_id")
            or gold_manifest.get("prefix") != gold_prefix):
        raise ValueError("Silver or Gold manifest is not verified or lineage differs")
    frame = spark.read.format("delta").load("s3a://delta-lake/" + silver_prefix + "table").cache()
    gold.validate_silver(frame)
    if frame.count() != silver_manifest["silver_rows"]:
        raise ValueError("Silver count differs from manifest")
    for name, expected in zip(("hourly", "daily", "weekly"), gold.aggregate_gold(frame)):
        actual = spark.read.format("delta").load(gold_prefix + name)
        if actual.count() != gold_manifest["counts"][name]:
            raise ValueError(f"Gold {name} count differs from manifest")
        require_equal(expected, actual, f"Gold {name} does not match Silver")
    selected = frame.select("dataset_id", "demand_mw", "source", "is_simulated", "payload_hash",
                            *[F.date_format(name, "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias(name) for name in ("event_time_utc", "publish_time_utc", "ingested_at_utc")])
    records = [json.loads(row) for row in selected.toJSON().collect()]
    return {**load_records(conn, records, verify_before_commit=verify_facts), "silver_run_id": silver_run, "gold_prefix": gold_prefix}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver-run", required=True)
    parser.add_argument("--gold-prefix", required=True)
    args = parser.parse_args()
    endpoint = os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://")
    access = os.getenv("MINIO_ROOT_USER", "energy_local")
    secret = os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me")
    client = Minio(endpoint, access_key=access, secret_key=secret, secure=False)
    with delta_writer_lock():
        spark = create_delta_spark(endpoint, access, secret, "energy-delta-warehouse")
        try:
            with psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("POSTGRES_PORT", "15432")),
                                 dbname=os.getenv("POSTGRES_DB", "energy"), user=os.getenv("POSTGRES_USER", "energy_local"),
                                 password=os.getenv("POSTGRES_PASSWORD", "local_only_change_me")) as conn:
                print(json.dumps(load_delta(client, spark, conn, args.silver_run, args.gold_prefix)))
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
