"""Synthetic exact-lag fixtures; no network or production data."""
from datetime import datetime, timedelta, timezone

import pytest

from energy.ml.input_coverage import diagnose_inputs
from energy.ml.forecasting import forecast_targets


def test_full_coverage_requires_every_exact_lag():
    origin = datetime(2025, 3, 30, tzinfo=timezone.utc)
    targets = forecast_targets(origin)
    rows = [{'event_time_utc': t - timedelta(hours=lag),
             'publish_time_utc': t - timedelta(hours=lag - 1)}
            for t in targets for lag in (48, 168)]
    full = diagnose_inputs(rows, origin, 'weekly_calendar')
    assert full['eligible_slots'] == 48
    del rows[0]
    partial = diagnose_inputs(rows, origin, 'weekly_calendar')
    assert partial['eligible_slots'] == 47
    assert partial['targets'][0]['issues'][0]['reason'] == 'missing_observation'
    assert partial['reason_counts'] == {'lag_48h:missing_observation': 1}


def test_reasons_keep_null_publications_and_late_revisions_distinct():
    origin = datetime(2025, 1, 1, tzinfo=timezone.utc)
    target = forecast_targets(origin)[0]
    rows = [{'event_time_utc': target - timedelta(hours=48), 'publish_time_utc': None},
            {'event_time_utc': target - timedelta(hours=168), 'publish_time_utc': origin}]
    result = diagnose_inputs(rows, origin, 'weekly_calendar')
    assert [i['reason'] for i in result['targets'][0]['issues']] == [
        'unknown_publication_time', 'published_after_cutoff']
    assert result['eligible_slots'] == 0


def test_duplicate_or_naive_observations_and_unknown_profile_rejected():
    origin = datetime(2025, 1, 1, tzinfo=timezone.utc)
    row = {'event_time_utc': origin, 'publish_time_utc': origin}
    with pytest.raises(ValueError, match='duplicate'):
        diagnose_inputs([row, row], origin, 'legacy')
    with pytest.raises(ValueError, match='timezone'):
        diagnose_inputs([dict(row, event_time_utc=origin.replace(tzinfo=None))], origin, 'legacy')
    with pytest.raises(ValueError, match='feature set'):
        diagnose_inputs([], origin, 'unsupported')


def test_legacy_does_not_require_weekly_input():
    origin = datetime(2025, 1, 1, tzinfo=timezone.utc)
    target = forecast_targets(origin)[0]
    row = {'event_time_utc': target - timedelta(hours=48), 'publish_time_utc': target - timedelta(hours=47)}
    assert diagnose_inputs([row], origin, 'legacy')['eligible_slots'] == 1
    assert diagnose_inputs([row], origin, 'weekly_calendar')['eligible_slots'] == 0
