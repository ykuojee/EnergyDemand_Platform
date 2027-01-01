"""Opt-in Delta/S3A smoke test on an isolated, disposable MinIO bucket."""
import os
import sys
import uuid

import pytest

delta = pytest.importorskip("delta")
from minio import Minio
from pyspark.sql import SparkSession


@pytest.mark.skipif(os.getenv("RUN_DELTA_MINIO_TEST") != "1", reason="opt-in MinIO and Maven access")
def test_delta_minio_roundtrip():
    endpoint = os.getenv("MINIO_ENDPOINT", "127.0.0.1:19000").removeprefix("http://")
    access_key = os.getenv("MINIO_ROOT_USER", "energy_local")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me")
    client = Minio(endpoint, access_key=access_key, secret_key=secret_key, secure=False)
    bucket = "energy-delta-test-" + uuid.uuid4().hex
    client.make_bucket(bucket)
    spark = None
    try:
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        os.environ["PYSPARK_PYTHON"] = sys.executable
        builder = (SparkSession.builder.master("local[2]").appName("delta-minio-test")
                   .config("spark.ui.enabled", "false")
                   .config("spark.sql.shuffle.partitions", "2")
                   .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
        spark = delta.configure_spark_with_delta_pip(builder, extra_packages=["org.apache.hadoop:hadoop-aws:3.3.4"]).getOrCreate()
        config = spark.sparkContext._jsc.hadoopConfiguration()
        config.set("fs.s3a.endpoint", "http://" + endpoint)
        config.set("fs.s3a.path.style.access", "true")
        config.set("fs.s3a.connection.ssl.enabled", "false")
        config.set("fs.s3a.access.key", access_key)
        config.set("fs.s3a.secret.key", secret_key)
        config.set("fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        path = f"s3a://{bucket}/synthetic"
        spark.createDataFrame([(1, 100.0)], "id int, value double").write.format("delta").save(path)
        assert spark.read.format("delta").load(path).first().value == 100.0
        assert any(obj.object_name.startswith("synthetic/_delta_log/") for obj in client.list_objects(bucket, recursive=True))
    finally:
        if spark:
            spark.stop()
        for obj in client.list_objects(bucket, recursive=True):
            client.remove_object(bucket, obj.object_name)
        client.remove_bucket(bucket)
