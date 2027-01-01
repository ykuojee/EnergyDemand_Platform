"""Offline checks use synthetic values only to exercise forecast contracts."""
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from energy.ml.forecasting import forecast_targets, snapshot_digest, validate_predictions


def test_next_day_grid_crosses_year_boundary_without_duplicate_targets():
    origin = datetime(2025, 12, 31, 23, 47, tzinfo=timezone.utc)
    targets = forecast_targets(origin)
    assert len(set(targets)) == 48
    assert targets[0] == datetime(2026, 1, 1, tzinfo=timezone.utc)
    assert targets[-1] == datetime(2026, 1, 1, 23, 30, tzinfo=timezone.utc)
    assert origin < targets[0] and targets[-1] <= origin + timedelta(hours=24)


def test_target_grid_is_absolute_utc_across_london_dst_change():
    origin = datetime(2025, 3, 30, 0, 15, tzinfo=ZoneInfo("Europe/London"))
    targets = forecast_targets(origin)
    assert len(targets) == len(set(targets)) == 48
    assert targets[-1] - targets[0] == timedelta(hours=23, minutes=30)
    assert all(target.tzinfo == timezone.utc for target in targets)


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), -1.0])
def test_invalid_predictions_are_rejected_without_clipping(bad):
    origin = datetime(2026, 1, 1, tzinfo=timezone.utc)
    predictions = [(target, 100.0) for target in forecast_targets(origin)]
    predictions[0] = (predictions[0][0], bad)
    with pytest.raises(ValueError, match="finite and non-negative"):
        validate_predictions(origin, predictions, origin)


def test_incomplete_and_late_forecasts_are_rejected():
    origin = datetime(2026, 1, 1, tzinfo=timezone.utc)
    predictions = [(target, 100.0) for target in forecast_targets(origin)]
    with pytest.raises(ValueError, match="48 future"):
        validate_predictions(origin, predictions[:-1], origin)
    with pytest.raises(ValueError, match="too late"):
        validate_predictions(origin, predictions, origin + timedelta(minutes=30))


def test_source_digest_is_stable_and_detects_changed_input():
    assert snapshot_digest([{"a": 1, "b": 2}]) == snapshot_digest([{"b": 2, "a": 1}])
    assert snapshot_digest([{"a": 1}]) != snapshot_digest([{"a": 2}])


def test_partial_publication_requires_explicit_opt_in_and_no_duplicate_targets():
    origin = datetime(2026, 1, 1, tzinfo=timezone.utc)
    targets = forecast_targets(origin)
    partial = [(targets[0], 100.0), (targets[2], 101.0)]
    validate_predictions(origin, partial, origin, allow_partial=True)
    with pytest.raises(ValueError, match="complete ordered"):
        validate_predictions(origin, partial, origin)
    with pytest.raises(ValueError, match="ordered subset"):
        validate_predictions(origin, partial + partial, origin, allow_partial=True)
