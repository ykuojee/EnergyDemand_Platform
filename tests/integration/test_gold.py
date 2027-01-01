"""Deterministic fixtures: values are synthetic and never published as real."""
import os
import sys
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest
from pyspark.sql import SparkSession

from energy.processing.gold import aggregate_gold, validate_silver


@pytest.fixture(scope="module")
def spark():
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    session = (SparkSession.builder.master("local[2]").appName("gold-tests")
               .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    yield session
    session.stop()


def frame(spark, rows):
    return spark.createDataFrame(rows, "dataset_id string, event_time_utc timestamp, demand_mw double, is_simulated boolean")


def test_partial_coverage_energy_and_weighted_week(spark):
    utc = timezone.utc
    rows = [("ATL", datetime(2025, 1, 6, 0, 0, tzinfo=utc), 100.0, False),
            ("ATL", datetime(2025, 1, 6, 0, 30, tzinfo=utc), 200.0, False),
            ("ATL", datetime(2025, 1, 7, 0, 0, tzinfo=utc), 300.0, False)]
    data = frame(spark, rows)
    validate_silver(data)
    hourly, daily, weekly = aggregate_gold(data)
    days = {str(row.local_date): row for row in daily.collect()}
    assert days["2025-01-06"].energy_mwh == 150.0
    assert days["2025-01-06"].observed_slots == 2 and days["2025-01-06"].expected_slots == 48
    assert days["2025-01-07"].coverage == pytest.approx(1 / 48)
    assert sorted(row.coverage for row in hourly.collect()) == [0.5, 1.0]
    result = weekly.first()
    assert result.mean_mw == pytest.approx(200.0)  # (100 + 200 + 300) / 3
    assert result.energy_mwh == 300.0 and result.observed_days == 2
    assert result.coverage_observed_days == pytest.approx(3 / 96)
    assert result.expected_slots_week == 336
    assert result.coverage_week == pytest.approx(3 / 336)


@pytest.mark.parametrize("day,expected", [("2025-03-30", 46), ("2025-10-26", 50)])
def test_dst_expected_slots_and_repeated_hours(spark, day, expected):
    start_local = datetime.fromisoformat(day).replace(tzinfo=ZoneInfo("Europe/London"))
    start = start_local.astimezone(timezone.utc)
    end = (start_local + timedelta(days=1)).astimezone(timezone.utc)
    records = []
    while start < end:
        records.append(("ATL", start, 100.0, False))
        start += timedelta(minutes=30)
    data = frame(spark, records)
    validate_silver(data)
    hourly, daily, weekly = aggregate_gold(data)
    result = daily.first()
    assert result.expected_slots == expected and result.observed_slots == expected
    assert result.coverage == 1.0 and result.energy_mwh == expected * 50.0
    assert hourly.count() == expected // 2
    assert weekly.first().expected_slots_week == 6 * 48 + expected


def test_reject_duplicate_and_simulated(spark):
    row = ("ATL", datetime(2025, 1, 1, tzinfo=timezone.utc), 100.0, False)
    with pytest.raises(ValueError, match="duplicate"):
        validate_silver(frame(spark, [row, row]))
    with pytest.raises(ValueError, match="simulated"):
        validate_silver(frame(spark, [(row[0], row[1], row[2], True)]))
