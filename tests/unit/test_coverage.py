from datetime import datetime, timedelta, timezone

import pytest

from energy.ml.coverage import coverage


def test_coverage_counts_endpoints_and_month_boundary():
    start = datetime(2025, 1, 31, 23, 30, tzinfo=timezone.utc)
    report = coverage(start, start + timedelta(hours=2), [start + timedelta(minutes=30), start + timedelta(hours=1)])
    assert (report["expected"], report["observed"], report["missing"]) == (4, 2, 2)
    assert [(m["month"], m["missing"]) for m in report["months"]] == [("2025-01", 1), ("2025-02", 1)]
    assert [g["missing_slots"] for g in report["gaps"]] == [1, 1]
    assert report["gaps"][-1]["end_utc"] == report["end_utc"]


def test_coverage_empty_and_duplicate_rejected():
    start = datetime(2025, 1, 1, tzinfo=timezone.utc)
    end = start + timedelta(hours=1)
    assert coverage(start, end, [])["gaps"][0]["missing_slots"] == 2
    with pytest.raises(ValueError, match="duplicate"):
        coverage(start, end, [start, start])
    with pytest.raises(ValueError, match="outside"):
        coverage(start, end, [end])


def test_coverage_requires_aligned_aware_timestamps():
    start = datetime(2025, 1, 1, tzinfo=timezone.utc)
    with pytest.raises(ValueError, match="timezone"):
        coverage(start.replace(tzinfo=None), start + timedelta(hours=1), [])
    with pytest.raises(ValueError, match="half-hour"):
        coverage(start, start + timedelta(minutes=15), [])
    with pytest.raises(ValueError, match="precede"):
        coverage(start, start, [])
