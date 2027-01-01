"""Synthetic data exercise chronological windows and model comparison offline."""
import os
import sys
from datetime import datetime, timedelta, timezone

import pytest

pytest.importorskip("mlflow")
from pyspark.sql import SparkSession
from energy.ml.backtest import select_model, train_and_score, validate_windows
from energy.ml.features import build_examples


def dt(day): return datetime(2025, 1, day, tzinfo=timezone.utc)


def test_windows_reject_overlap_and_undersized_holdout():
    validate_windows(dt(1), dt(25), [dt(10), dt(15)], dt(20))
    with pytest.raises(ValueError, match="strictly increasing"):
        validate_windows(dt(1), dt(25), [dt(15), dt(10)], dt(20))
    with pytest.raises(ValueError, match="24-hour"):
        validate_windows(dt(1), dt(21), [dt(10), dt(15)], dt(20))


def test_selection_uses_weighted_validation_only():
    folds = [{"test_examples": 100, "baseline": {"mae": 0.5}, "models": {"linear": {"mae": 1}, "random_forest": {"mae": 2}}},
             {"test_examples": 10, "baseline": {"mae": 0.5}, "models": {"linear": {"mae": 8}, "random_forest": {"mae": 3}}}]
    choice, metrics = select_model(folds)
    assert choice == "linear" and metrics["linear"] == pytest.approx(180 / 110)
    assert metrics["baseline"] == pytest.approx(0.5)


@pytest.mark.parametrize("feature_set", ["legacy", "weekly_calendar"])
def test_models_and_baseline_use_same_chronological_test_window(feature_set):
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    spark = (SparkSession.builder.master("local[2]").appName("ml-backtest-fixture")
             .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    try:
        rows = [(dt(1) + timedelta(minutes=30 * i), dt(1) + timedelta(minutes=30 * i, hours=1), float(1000 + i % 48)) for i in range(15 * 48)]
        frame = spark.createDataFrame(rows, "event_time_utc timestamp, publish_time_utc timestamp, demand_mw double")
        result, _ = train_and_score(build_examples(frame, feature_set), dt(11), dt(15), feature_set=feature_set)
        assert result["test_examples"] == result["expected_test_slots"] == 144
        assert result["eligible_test_coverage"] == 1
        assert set(result["models"]) == {"linear", "random_forest"}
        assert all(value >= 0 for value in result["baseline"].values())
        if feature_set == "weekly_calendar":
            assert result["weekly_baseline"]["mae"] == 0
            _, metrics = select_model([result])
            assert "weekly_baseline" in metrics
    finally:
        spark.stop()
