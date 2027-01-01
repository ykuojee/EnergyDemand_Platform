"""Fixtures are synthetic; checks commit gating and raw-to-Silver provenance."""
import hashlib
import json
from datetime import datetime, timezone

import pytest

pytest.importorskip("delta")
pytest.importorskip("great_expectations")
from energy.ingestion.stream import event
from energy.processing.delta_bronze import snapshot_id
from energy.processing.delta_bronze_silver import decode_bronze_rows


def entry(kind, key, data, manifest_key=None, manifest=None, stamp=None, source=None):
    return (kind, key, manifest_key, manifest, stamp, source, None, hashlib.sha256(data).hexdigest(), data)


def inputs():
    observation = {"startTime": "2025-01-01T00:00:00Z", "publishTime": "2025-01-01T01:00:00Z", "settlementDate": "2025-01-01", "settlementPeriod": 1, "quantity": 10}
    raw_batch = json.dumps({"data": [observation]}).encode()
    stamp = "2025-01-01T02:00:00Z"
    manifest = json.dumps({"raw_path": "raw/a.json", "sha256": hashlib.sha256(raw_batch).hexdigest(), "row_count": 1, "ingested_at_utc": stamp}).encode()
    envelope = event(observation, "polling", datetime(2025, 1, 1, 2, tzinfo=timezone.utc))
    replay = event(observation, "replay", datetime(2025, 1, 1, 2, tzinfo=timezone.utc))
    stage = json.dumps({**observation, "payload_hash": envelope["payload_hash"], "ingested_at_utc": "2025-01-01T02:00:00.000Z", "source": "rest", "is_simulated": False, "dataset_id": "ATL"}).encode()
    stage_key = "structured/staging/real/valid/epoch/topic/0/1.json"
    marker = json.dumps({"real_objects": [{"key": stage_key, "sha256": hashlib.sha256(stage).hexdigest()}]}).encode()
    rows = [entry("batch_manifest", "atl/raw/a.json", raw_batch, "atl/manifests/a.json", manifest, stamp, "rest"),
            entry("kafka_raw", "structured/raw/epoch/topic/0/1.json", json.dumps(envelope).encode()),
            entry("kafka_raw", "structured/raw/epoch/topic/0/2.json", json.dumps(replay).encode()),
            entry("kafka_raw", "structured/raw/epoch/topic/0/3.json", json.dumps(envelope).encode()),
            entry("stream_commit", "structured/commits/epoch/0.json", marker),
            entry("stream_valid_evidence", stage_key, stage)]
    return rows


def test_selects_committed_real_and_excludes_replay():
    rows = inputs()
    records, counts = decode_bronze_rows(list(reversed(rows)), snapshot_id(rows))
    assert counts == {"batch_rows": 1, "stream_rows": 1, "commit_markers": 1}
    assert len(records) == 2 and all(x["quantity"] == 10 for x in records)
    assert records[1]["ingested_at_utc"] == "2025-01-01T02:00:00.000Z"


def test_rejects_missing_evidence_and_missing_commit():
    rows = inputs()
    missing = rows[:-1]
    with pytest.raises(ValueError, match="missing or corrupted"):
        decode_bronze_rows(missing, snapshot_id(missing))
    no_commit = [x for x in rows if x[0] != "stream_commit"]
    with pytest.raises(ValueError, match="lacks stream commit"):
        decode_bronze_rows(no_commit, snapshot_id(no_commit))


def test_rejects_replay_marked_committed():
    rows = inputs()
    replay_data = rows[2][-1]
    rows[1] = entry("kafka_raw", rows[1][1], replay_data)
    with pytest.raises(ValueError, match="disagrees"):
        decode_bronze_rows(rows, snapshot_id(rows))


def test_rejects_changed_raw_bytes():
    rows = inputs()
    identity = snapshot_id(rows)
    rows[1] = (*rows[1][:-1], b"changed")
    with pytest.raises(ValueError, match="checksum"):
        decode_bronze_rows(rows, identity)


def test_failed_quality_prevents_any_publication(monkeypatch):
    from unittest.mock import MagicMock
    from energy.processing import delta_bronze_silver as pipeline
    client = MagicMock()
    client.bucket_exists.return_value = True
    spark = MagicMock()
    spark.read.json.return_value.columns = ["startTime", "publishTime", "settlementDate", "settlementPeriod", "quantity"]
    invalid = MagicMock()
    invalid.columns = ["_bronze_source_ref", "quality_reason"]
    latest = MagicMock()
    monkeypatch.setattr(pipeline, "decode_bronze_rows", lambda *args: ([{"startTime": "2025-01-01T00:00:00Z"}], {}))
    monkeypatch.setattr(pipeline.atl, "normalize_atl", lambda _: (latest, invalid))
    monkeypatch.setattr(pipeline, "validate_silver", lambda _: None)
    monkeypatch.setattr(pipeline.quality, "validate_candidate", lambda _: {"success": False})
    monkeypatch.setattr(pipeline.F, "struct", lambda *args: None)
    monkeypatch.setattr(pipeline.F, "to_json", lambda *args: MagicMock())
    with pytest.raises(ValueError, match="Great Expectations"):
        pipeline.publish_silver(client, spark, "a" * 64)
    client.list_objects.assert_not_called()
    latest.select.return_value.cache.return_value.write.format.assert_not_called()
