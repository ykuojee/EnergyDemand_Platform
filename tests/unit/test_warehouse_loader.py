from datetime import timezone

import pytest

from energy.warehouse.loader import parse_utc, prepare_record


def sample():
    return {"dataset_id": "ATL", "source": "rest", "is_simulated": False,
            "event_time_utc": "2025-10-26T00:30:00Z", "publish_time_utc": "2025-10-26T02:00:00Z",
            "ingested_at_utc": "2025-10-26T03:00:00Z", "demand_mw": 100.0, "payload_hash": "a" * 64}


def test_repeated_london_hour_keeps_distinct_utc_instants():
    first = prepare_record(sample())
    second = prepare_record({**sample(), "event_time_utc": "2025-10-26T01:30:00Z"})
    assert first["date_key"] == second["date_key"] == 20251026
    assert first["time_key"] == second["time_key"] == 130
    assert first["event"] != second["event"]
    assert first["event"].tzinfo == timezone.utc


@pytest.mark.parametrize("change", [
    {"is_simulated": True}, {"event_time_utc": "2025-01-01T00:15:00Z"},
    {"event_time_utc": "2025-01-01T00:00:00"}, {"demand_mw": -1},
    {"demand_mw": float("nan")}, {"payload_hash": "bad"}, {"source": "replay"},
])
def test_invalid_records_are_rejected(change):
    with pytest.raises(ValueError):
        prepare_record({**sample(), **change})


def test_nullable_publish_and_timezone_requirement():
    assert parse_utc(None, nullable=True) is None
    with pytest.raises(ValueError, match="timezone"):
        parse_utc("2025-01-01T00:00:00")
