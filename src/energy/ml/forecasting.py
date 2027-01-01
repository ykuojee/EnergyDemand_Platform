"""Immutable, atomic experimental forecasts with explicit optional partial coverage."""
import hashlib
import json
import math
from datetime import timedelta, timezone

FORECAST_LOCK = 7736202602


def forecast_targets(origin):
    if origin.tzinfo is None or origin.utcoffset() is None:
        raise ValueError("forecast origin must include a timezone")
    origin = origin.astimezone(timezone.utc)
    boundary = origin.replace(minute=(origin.minute // 30) * 30, second=0, microsecond=0)
    return [boundary + timedelta(minutes=30 * step) for step in range(1, 49)]


def validate_predictions(origin, predictions, generated_at, *, allow_partial=False):
    targets = [row[0] for row in predictions]
    expected = forecast_targets(origin)
    if not targets or len(set(targets)) != len(targets) or targets != sorted(targets) or any(t not in expected for t in targets):
        raise ValueError("forecast targets must be a non-empty ordered subset of the 48 future half-hours")
    if not allow_partial and targets != expected:
        raise ValueError("a complete ordered set of 48 future half-hours is required")
    if generated_at < origin or predictions[0][0] <= generated_at:
        raise ValueError("forecast was generated too late; choose a new origin")
    if any(not math.isfinite(value) or value < 0 for _, value in predictions):
        raise ValueError("forecasts must be finite and non-negative; no clipping is applied")


def snapshot_digest(snapshot):
    return hashlib.sha256(json.dumps(snapshot, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def publish_forecast(conn, metadata, predictions):
    origin = metadata["forecast_origin_utc"]
    validate_predictions(origin, predictions, metadata["generated_at_utc"], allow_partial=metadata.get("allow_partial", False))
    if len(metadata["inputs_snapshot"]) != len(predictions) or snapshot_digest(metadata["inputs_snapshot"]) != metadata["source_sha256"]:
        raise ValueError("input snapshot does not match its fingerprint")
    key = (metadata["model_version"], origin)
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (FORECAST_LOCK,))
            cur.execute("SELECT source_sha256 FROM forecast_runs WHERE model_version=%s AND forecast_origin_utc=%s", key)
            existing = cur.fetchone()
            if existing:
                cur.execute("SELECT target_time_utc,predicted_mw FROM fact_forecast WHERE model_version=%s AND forecast_origin_utc=%s ORDER BY target_time_utc", key)
                if existing[0] != metadata["source_sha256"] or cur.fetchall() != predictions:
                    raise ValueError("published forecasts are immutable; use a new origin")
                return "unchanged"
            cur.execute("""INSERT INTO forecast_runs
                (model_version,forecast_origin_utc,generated_at_utc,feature_set,status,expected_slots,
                 source_sha256,model_source_sha256,model_training_end_utc,model_evaluation_end_utc,inputs_snapshot,published_slots,request_id)
                VALUES (%s,%s,%s,%s,'experimental',48,%s,%s,%s,%s,%s::jsonb,%s,%s)""",
                (*key, metadata["generated_at_utc"], metadata["feature_set"], metadata["source_sha256"],
                 metadata["model_source_sha256"], metadata["model_training_end_utc"],
                 metadata["model_evaluation_end_utc"], json.dumps(metadata["inputs_snapshot"]), len(predictions), metadata.get("request_id")))
            cur.executemany("""INSERT INTO fact_forecast
                (model_version,forecast_origin_utc,target_time_utc,horizon_steps,predicted_mw)
                VALUES (%s,%s,%s,%s,%s)""",
                [(*key, target, math.ceil((target - origin).total_seconds() / 1800), value) for target, value in predictions])
    return "published"
