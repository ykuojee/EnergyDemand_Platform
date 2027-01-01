from datetime import datetime, timezone

import pytest

from energy.ingestion.refresh import refresh_window


def test_overlap_crosses_year_and_is_bounded():
    start, end = refresh_window(datetime(2025, 1, 1, 1, tzinfo=timezone.utc), 48)
    assert start.isoformat() == "2024-12-30"
    assert end.isoformat() == "2025-01-02"
    assert (end - start).days <= 7


@pytest.mark.parametrize("hours", [0, -1, 121])
def test_invalid_overlap(hours):
    with pytest.raises(ValueError):
        refresh_window(datetime.now(timezone.utc), hours)
