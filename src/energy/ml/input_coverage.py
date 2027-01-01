"""Explain exact-lag availability without inference, interpolation or writes."""
from collections import Counter
from datetime import timedelta, timezone

from energy.ml.forecasting import forecast_targets

LAGS = {'legacy': (48,), 'weekly_calendar': (48, 168)}


def diagnose_inputs(observations, origin, feature_set):
    """Recheck the current warehouse; this is not a historical as-of snapshot.

    Publication eligibility matches build_prediction_inputs: each exact lag
    must have been published by target minus 24h and by the actual issue time.
    """
    if feature_set not in LAGS:
        raise ValueError('unknown feature set')
    targets = forecast_targets(origin)
    origin = origin.astimezone(timezone.utc)
    indexed = {}
    for row in observations:
        event = row['event_time_utc']
        if event.tzinfo is None or event.utcoffset() is None:
            raise ValueError('observation timestamp must include a timezone')
        if event in indexed:
            raise ValueError('duplicate observation timestamp')
        published = row['publish_time_utc']
        if published is not None and (published.tzinfo is None or published.utcoffset() is None):
            raise ValueError('publication timestamp must include a timezone')
        indexed[event] = row
    counts, points = Counter(), []
    for target in targets:
        issues = []
        for lag in LAGS[feature_set]:
            required = target - timedelta(hours=lag)
            row = indexed.get(required)
            if row is None:
                reason = 'missing_observation'
            elif row['publish_time_utc'] is None:
                reason = 'unknown_publication_time'
            elif row['publish_time_utc'] > min(origin, target - timedelta(hours=24)):
                reason = 'published_after_cutoff'
            else:
                continue
            counts[f'lag_{lag}h:{reason}'] += 1
            issues.append({'lag_hours': lag, 'required_time_utc': required, 'reason': reason,
                           'publish_time_utc': row['publish_time_utc'] if row else None})
        points.append({'target_time_utc': target, 'eligible': not issues, 'issues': issues})
    return {'feature_set': feature_set, 'forecast_origin_utc': origin,
            'expected_slots': len(targets), 'eligible_slots': sum(p['eligible'] for p in points),
            'reason_counts': dict(counts), 'targets': points,
            'policy': 'exact_lags_no_imputation', 'scope': 'current_warehouse_recheck'}
