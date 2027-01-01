"""Synthetic fixtures check causality and missing timestamps, never real results."""
import os
import sys
from datetime import datetime, timedelta, timezone

import pytest
from pyspark.sql import SparkSession

from energy.ml.features import build_examples, build_prediction_inputs, chronological_split
from energy.ml.input_coverage import diagnose_inputs


@pytest.fixture(scope="module")
def spark():
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    session = (SparkSession.builder.master("local[2]").appName("ml-tests")
               .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    yield session
    session.stop()


def test_exact_lag_and_publication_availability(spark):
    t = datetime(2025, 1, 3, tzinfo=timezone.utc)
    rows = [(t - timedelta(hours=48), t - timedelta(hours=30), 100.0),
            (t, t + timedelta(hours=1), 110.0),
            (t + timedelta(minutes=30), t + timedelta(hours=2), 120.0),
            (t - timedelta(hours=47), t - timedelta(hours=22), 130.0),
            (t + timedelta(hours=1), t + timedelta(hours=2), 140.0)]
    data = spark.createDataFrame(rows, "event_time_utc timestamp, publish_time_utc timestamp, demand_mw double")
    result = build_examples(data).collect()
    assert len(result) == 1
    assert result[0].label == 110.0 and result[0].seasonal_mw == 100.0


def test_chronological_split_excludes_unpublished_and_embargo(spark):
    t = datetime(2025, 1, 5, tzinfo=timezone.utc)
    rows = [(t - timedelta(hours=1), t - timedelta(hours=25), t - timedelta(minutes=1)),
            (t - timedelta(minutes=30), t - timedelta(hours=24, minutes=30), t + timedelta(hours=1)),
            (t + timedelta(hours=1), t - timedelta(hours=23), t + timedelta(hours=2)),
            (t + timedelta(hours=24), t, t + timedelta(hours=25))]
    df = spark.createDataFrame(rows, "target_time_utc timestamp, origin_utc timestamp, label_published_utc timestamp")
    train, test = chronological_split(df, t)
    assert train.count() == 1
    assert test.count() == 1


@pytest.mark.parametrize("weekly_publication", ["available", "late", "missing"])
def test_weekly_lag_is_exact_and_available_at_origin_across_dst(spark, weekly_publication):
    t = datetime(2025, 3, 30, 1, tzinfo=timezone.utc)
    publication = {"available": t - timedelta(days=6), "late": t - timedelta(hours=23), "missing": None}[weekly_publication]
    rows = [(t - timedelta(hours=168), publication, 900.0),
            (t - timedelta(hours=48), t - timedelta(hours=47), 1000.0),
            (t, t + timedelta(hours=1), 1100.0),
            (t + timedelta(minutes=30), t + timedelta(hours=2), 1200.0),
            (t - timedelta(hours=47, minutes=30), t - timedelta(hours=46), 1001.0)]
    frame = spark.createDataFrame(rows, "event_time_utc timestamp, publish_time_utc timestamp, demand_mw double")
    examples = build_examples(frame, "weekly_calendar").collect()
    if weekly_publication != "available":
        assert not examples
        return
    assert len(examples) == 1  # No neighboring weekly row is substituted for t+30min.
    example = examples[0]
    assert example.weekly_mw == 900.0 and example.seasonal_mw == 1000.0
    assert example.weekly_time_utc == (t - timedelta(hours=168)).replace(tzinfo=None)
    assert example.hour_of_day == 2.0  # London summer time; lag stays 168 UTC hours.
    assert example.hour_sin ** 2 + example.hour_cos ** 2 == pytest.approx(1)
    assert example.week_sin ** 2 + example.week_cos ** 2 == pytest.approx(1)


def test_inference_needs_no_future_labels_and_matches_training_features(spark):
    t = datetime(2025, 4, 10, tzinfo=timezone.utc)
    past = [(t - timedelta(hours=168), t - timedelta(hours=167), 900.0),
            (t - timedelta(hours=48), t - timedelta(hours=47), 1000.0)]
    schema = "event_time_utc timestamp, publish_time_utc timestamp, demand_mw double"
    observations = spark.createDataFrame(past, schema)
    targets = spark.createDataFrame([(t,)], "target_time_utc timestamp")
    inference = build_prediction_inputs(observations, targets, "weekly_calendar").first()
    training = build_examples(spark.createDataFrame(past + [(t, t + timedelta(hours=1), 1100.0)], schema), "weekly_calendar").first()
    assert "label" not in inference.asDict()
    for name, value in inference.asDict().items():
        assert training[name] == value


def test_coverage_diagnosis_matches_spark_eligibility(spark):
    origin = datetime(2025, 4, 10, tzinfo=timezone.utc)
    targets = [origin + timedelta(minutes=30 * i) for i in range(1, 5)]
    rows = [(t - timedelta(hours=lag), t - timedelta(hours=lag - 1), 1000.0)
            for t in targets for lag in (48, 168)]
    rows[0] = (rows[0][0], None, rows[0][2])
    rows[3] = (rows[3][0], origin + timedelta(hours=1), rows[3][2])
    del rows[4]
    frame = spark.createDataFrame(rows, 'event_time_utc timestamp, publish_time_utc timestamp, demand_mw double')
    target_frame = spark.createDataFrame([(t,) for t in targets], 'target_time_utc timestamp')
    eligible = {r.target_time_utc.astimezone(timezone.utc) for r in
                build_prediction_inputs(frame, target_frame, 'weekly_calendar').collect()}
    report = diagnose_inputs([{'event_time_utc': event, 'publish_time_utc': pub} for event, pub, _ in rows], origin, 'weekly_calendar')
    assert {p['target_time_utc'] for p in report['targets'] if p['eligible']} == eligible
