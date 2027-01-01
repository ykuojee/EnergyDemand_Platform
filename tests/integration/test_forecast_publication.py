"""Opt-in PostgreSQL tests publish synthetic fixtures only in a disposable schema."""
from datetime import datetime, timedelta, timezone
import os

import pytest
import psycopg

from energy.ml.forecasting import forecast_targets, publish_forecast, snapshot_digest
from energy.ml.evaluate import evaluate_forecasts
from energy.warehouse.loader import load_records
from test_warehouse_live import record
from test_warehouse_live import connection

pytestmark = pytest.mark.skipif(os.getenv("RUN_POSTGRES_TEST") != "1", reason="requires local PostgreSQL")


def metadata():
    origin = datetime(2026, 1, 1, tzinfo=timezone.utc)
    snapshot = [{"synthetic_fixture": i} for i in range(48)]
    return {"model_version": "synthetic-test-only", "forecast_origin_utc": origin,
            "generated_at_utc": origin + timedelta(seconds=1), "feature_set": "weekly_calendar",
            "inputs_snapshot": snapshot, "source_sha256": snapshot_digest(snapshot),
            "model_source_sha256": "a" * 64, "model_training_end_utc": origin - timedelta(days=60),
            "model_evaluation_end_utc": origin - timedelta(days=1)}


def test_atomic_publication_idempotency_and_conflict(connection):
    meta = metadata()
    predictions = [(t, 1000.0 + i) for i, t in enumerate(forecast_targets(meta["forecast_origin_utc"]))]
    assert publish_forecast(connection, meta, predictions) == "published"
    assert publish_forecast(connection, meta, predictions) == "unchanged"
    changed = list(predictions)
    changed[0] = (changed[0][0], 2000.0)
    with pytest.raises(ValueError, match="immutable"):
        publish_forecast(connection, meta, changed)
    assert connection.execute("SELECT count(*) FROM fact_forecast").fetchone()[0] == 48


def test_insert_failure_rolls_back_metadata_and_all_predictions(connection):
    meta = metadata()
    predictions = [(t, 1000.0) for t in forecast_targets(meta["forecast_origin_utc"])]
    connection.execute("ALTER TABLE fact_forecast ADD CONSTRAINT synthetic_limit CHECK (horizon_steps < 48)")
    with pytest.raises(psycopg.errors.CheckViolation):
        publish_forecast(connection, meta, predictions)
    assert connection.execute("SELECT count(*) FROM forecast_runs").fetchone()[0] == 0
    assert connection.execute("SELECT count(*) FROM fact_forecast").fetchone()[0] == 0


def test_partial_run_stores_coverage_without_filling_missing_targets(connection):
    meta = metadata()
    meta["allow_partial"] = True
    meta["inputs_snapshot"] = meta["inputs_snapshot"][:2]
    meta["source_sha256"] = snapshot_digest(meta["inputs_snapshot"])
    targets = forecast_targets(meta["forecast_origin_utc"])
    publish_forecast(connection, meta, [(targets[0], 1000.0), (targets[2], 1001.0)])
    assert connection.execute("SELECT published_slots,expected_slots FROM forecast_runs").fetchone() == (2, 48)
    assert connection.execute("SELECT count(*) FROM fact_forecast").fetchone()[0] == 2
    assert connection.execute("SELECT horizon_steps FROM fact_forecast ORDER BY target_time_utc").fetchall() == [(1,), (3,)]


def test_evaluation_waits_for_actual_publication_and_freezes_first_actual(connection):
    meta = metadata()
    origin = meta["forecast_origin_utc"]
    targets = forecast_targets(origin)[:2]
    meta["allow_partial"] = True
    meta["inputs_snapshot"] = [{"target_time_utc": t.isoformat(), "seasonal_mw": 90.0, "weekly_mw": 95.0} for t in targets]
    meta["source_sha256"] = snapshot_digest(meta["inputs_snapshot"])
    publish_forecast(connection, meta, [(targets[0], 100.0), (targets[1], 120.0)])
    actual = record(event=targets[0].isoformat(), publish=(origin + timedelta(hours=1)).isoformat(), demand=110.0)
    actual["ingested_at_utc"] = (origin + timedelta(hours=1, minutes=5)).isoformat()
    load_records(connection, [actual], run_id="synthetic_actual")
    assert evaluate_forecasts(connection, origin + timedelta(minutes=45))["new_scores"] == 0
    assert evaluate_forecasts(connection, origin + timedelta(hours=1, minutes=2))["new_scores"] == 0
    assert evaluate_forecasts(connection, origin + timedelta(hours=2))["new_scores"] == 1
    assert connection.execute("SELECT mae_mw,rmse_mw,baseline_weekly_mae_mw,scored_slots FROM vw_forecast_scores").fetchone() == (10.0, 10.0, 15.0, 1)
    actual.update(demand_mw=500.0, publish_time_utc=(origin + timedelta(hours=3)).isoformat(),
                  ingested_at_utc=(origin + timedelta(hours=3, minutes=1)).isoformat(), payload_hash="b" * 64)
    load_records(connection, [actual], run_id="synthetic_revision")
    assert evaluate_forecasts(connection, origin + timedelta(hours=4))["new_scores"] == 0
    assert connection.execute("SELECT actual_mw FROM forecast_evaluations").fetchone()[0] == 110.0
