"""Use synthetic fixtures only; no network or external data."""
import os
import sys
from datetime import datetime, timezone

import pytest
from pyspark.sql import SparkSession

pytest.importorskip("great_expectations")
from energy.processing.gx_quality import validate_candidate


@pytest.fixture(scope="module")
def spark():
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    session = (SparkSession.builder.master("local[2]").appName("gx-quality-tests")
               .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    yield session
    session.stop()


def test_valid_candidate_and_duplicate_failure(spark):
    record = ("ATL", datetime(2025, 1, 1, tzinfo=timezone.utc), 123.0, False)
    schema = "dataset_id string, event_time_utc timestamp, demand_mw double, is_simulated boolean"
    assert validate_candidate(spark.createDataFrame([record], schema))["success"]
    result = validate_candidate(spark.createDataFrame([record, record], schema))
    assert not result["success"]
    assert any(not check["success"] and "unique" in check["expectation"].lower() for check in result["checks"])
