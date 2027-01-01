"""Publish a verified, GX-approved Silver snapshot to an isolated Delta table.

This is a migration pilot, not a replacement for the existing Silver pipeline.
Only one writer may run across the entire deployment at a time.
"""
import argparse
import json
import os
import sys
import tempfile
from pathlib import Path

from delta import configure_spark_with_delta_pip
from minio import Minio
from pyspark.sql import SparkSession, functions as F

from energy.processing.gold import validate_silver
from energy.processing.delta_lock import delta_writer_lock
from energy.processing.publish_gold import fetch_silver


def create_delta_spark(endpoint, access_key, secret_key, app_name):
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    builder = (SparkSession.builder.master("local[2]").appName(app_name)
               .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    if os.getenv("ENERGY_IVY_DIR"):
        builder = builder.config("spark.jars.ivy", os.environ["ENERGY_IVY_DIR"])
    spark = configure_spark_with_delta_pip(builder, extra_packages=["org.apache.hadoop:hadoop-aws:3.3.4"]).getOrCreate()
    config = spark.sparkContext._jsc.hadoopConfiguration()
    for key, value in {"fs.s3a.endpoint": "http://" + endpoint, "fs.s3a.path.style.access": "true",
                       "fs.s3a.connection.ssl.enabled": "false", "fs.s3a.access.key": access_key,
                       "fs.s3a.secret.key": secret_key,
                       "fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"}.items():
        config.set(key, value)
    return spark


def publish_delta_silver(client, spark, snapshot_id, workdir, bucket="delta-lake"):
    """Verify the source snapshot and publish one immutable Delta table."""
    if not client.bucket_exists(bucket):
        raise ValueError("Delta bucket does not exist; create it explicitly")
    workdir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="delta-silver-", dir=workdir) as temp:
        source_path = Path(temp) / "silver"
        _, manifest = fetch_silver(client, snapshot_id, source_path)
        if manifest.get("great_expectations", {}).get("success") is not True:
            raise ValueError("source snapshot does not have a successful Great Expectations report")
        source = spark.read.parquet(str(source_path))
        validate_silver(source)
        count = source.count()
        if count != manifest["latest_rows"]:
            raise ValueError("source row count differs from manifest")
        source = source.withColumn("source_snapshot_id", F.lit(snapshot_id))
        destination = f"s3a://{bucket}/silver/atl/{snapshot_id}"
        # No overwrite or cleanup: a failed/partial run is left for inspection.
        source.write.format("delta").mode("errorifexists").save(destination)
        restored = spark.read.format("delta").load(destination)
        columns = source.columns
        if restored.count() != count or source.select(columns).exceptAll(restored.select(columns)).limit(1).count() or restored.select(columns).exceptAll(source.select(columns)).limit(1).count():
            raise ValueError("Delta table differs from verified Silver source")
        return {"status": "stored_and_verified", "source_snapshot_id": snapshot_id,
                "rows": count, "table": destination}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--workdir", type=Path, default=Path("data/delta-work"))
    args = parser.parse_args()
    endpoint = os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://")
    access_key = os.getenv("MINIO_ROOT_USER", "energy_local")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me")
    client = Minio(endpoint, access_key=access_key, secret_key=secret_key, secure=False)
    with delta_writer_lock():
        spark = create_delta_spark(endpoint, access_key, secret_key, "energy-delta-silver-pilot")
        try:
            print(json.dumps(publish_delta_silver(client, spark, args.snapshot, args.workdir)))
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
