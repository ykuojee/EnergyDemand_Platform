"""Opt-in Delta Lake local smoke test; first run resolves Maven artifacts."""
import os
import sys

import pytest
delta = pytest.importorskip("delta")
from pyspark.sql import SparkSession


@pytest.mark.skipif(os.getenv("RUN_DELTA_TEST") != "1", reason="opt-in Delta Maven resolution")
def test_delta_local_roundtrip(tmp_path):
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    builder = (SparkSession.builder.master("local[2]").appName("delta-local-test")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    spark = delta.configure_spark_with_delta_pip(builder).getOrCreate()
    try:
        path = str(tmp_path / "delta")
        spark.createDataFrame([(1, 100.0)], "id int, value double").write.format("delta").save(path)
        assert spark.read.format("delta").load(path).first().value == 100.0
        assert (tmp_path / "delta" / "_delta_log").is_dir()
    finally:
        spark.stop()
