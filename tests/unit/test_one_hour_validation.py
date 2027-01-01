"""Offline synthetic monitoring events; never used as project data."""
import importlib.util
from pathlib import Path
import sys

SCRIPTS = Path(__file__).resolve().parents[2] / 'scripts'
sys.path.insert(0, str(SCRIPTS))
spec = importlib.util.spec_from_file_location('one_hour_validation', SCRIPTS / 'validate_one_hour.py')
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


def synthetic_samples():
    from datetime import datetime, timedelta, timezone
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return [{'at_utc': (start + timedelta(minutes=i)).isoformat(), 'errors': [],
             'http': {'api': 200, 'dashboard': 200},
             'alerts': [{'health': 'ok'}] * 5,
             'database': {'demand': {'duplicates': 0, 'latest_ingestion': str(i)},
                          'forecast_duplicates': 0, 'forecast': {'origin': i},
                          'cycles': [{'run_id': 'forecast-cycle:scheduled__' + str(j),
                                      'status': 'success'} for j in range(2)]}}
            for i in range(61)]


def test_short_observation_cannot_pass():
    result = runner.assess(synthetic_samples(), 3599, True)
    assert result['status'] == 'needs_review'
    assert not result['checks']['one_hour_observed']


def test_sleep_gap_cannot_be_counted_as_continuous_observation():
    rows = synthetic_samples()
    del rows[15:25]
    assert not runner.assess(rows, 3600, True)['checks']['one_hour_observed']


def test_failed_or_missing_cycles_do_not_pass():
    rows = synthetic_samples()
    for row in rows:
        row['database']['cycles'] = []
    result = runner.assess(rows, 3600, True)
    assert not result['checks']['two_scheduled_starts']
    assert not result['checks']['scheduled_cycle_completed']
    assert result['status'] == 'needs_review'


def test_coverage_alert_is_preserved_without_invalidating_service_test():
    rows = synthetic_samples()
    for row in rows:
        row['alerts'][0]['state'] = 'firing'
    assert runner.assess(rows, 3600, True)['status'] == 'verified'
    rows[-1]['http']['api'] = None
    assert runner.assess(rows, 3600, True)['status'] == 'needs_review'
