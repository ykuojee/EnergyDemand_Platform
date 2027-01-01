"""Offline Spark checks; synthetic inputs are never represented as Elexon data."""
import os
import sys
import io
import json
from datetime import datetime, timedelta, timezone
from datetime import date
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
from pyspark.sql import SparkSession
from minio.error import S3Error

from energy.processing.atl import normalize_atl
from energy.processing.snapshot import build_snapshot
from energy.ingestion.backfill import backfill
from energy.ingestion.bronze import publish
from energy.ingestion.stream import event
from energy.processing.structured_stream import process_batch
from energy.processing.watermark import start_query
from energy.processing.watermark_restore import restore
from energy.processing.publish_gold import publish_gold


@pytest.fixture(scope="module")
def spark():
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    session = (SparkSession.builder.master("local[2]").appName("energy-tests")
        .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    yield session
    session.stop()


def test_revisions_invalid_values_and_dst_instants(spark):
    rows = [
        ("2025-10-26T00:30:00Z", "2025-10-26T02:00:00Z", "2025-10-26", 4, 10.0),
        ("2025-10-26T00:30:00Z", "2025-10-26T03:00:00Z", "2025-10-26", 4, 11.0),
        ("2025-10-26T00:30:00Z", "2025-10-26T03:00:00Z", "2025-10-26", 4, 11.0),
        ("2025-10-26T01:30:00Z", "2025-10-26T03:00:00Z", "2025-10-26", 6, 12.0),
        ("2025-10-26T02:00:00Z", "2025-10-26T03:00:00Z", "2025-10-26", 7, -1.0),
        ("invalid", "2025-10-26T03:00:00Z", "2025-10-26", 8, 1.0),
    ]
    frame = spark.createDataFrame(rows, ["startTime", "publishTime", "settlementDate", "settlementPeriod", "quantity"])
    latest, invalid = normalize_atl(frame)
    values = {row.event_time: row.quantity for row in latest.selectExpr("cast(event_time_utc as string) as event_time", "quantity").collect()}
    assert values == {"2025-10-26 00:30:00": 11.0, "2025-10-26 01:30:00": 12.0}
    assert {row.quality_reason for row in invalid.collect()} == {"negative_quantity", "invalid_event_time"}


@pytest.mark.parametrize("day,expected", [("2025-03-30", 46), ("2025-10-26", 50)])
def test_complete_dst_days(spark, day, expected):
    local = datetime.fromisoformat(day).replace(tzinfo=ZoneInfo("Europe/London"))
    start = local.astimezone(timezone.utc)
    end = (local + timedelta(days=1)).astimezone(timezone.utc)
    rows = []
    instant = start
    while instant < end:
        rows.append((instant.isoformat(), "2025-11-01T00:00:00Z", day, len(rows) + 1, 1.0))
        instant += timedelta(minutes=30)
    assert len(rows) == expected
    latest, invalid = normalize_atl(spark.createDataFrame(rows, ["startTime", "publishTime", "settlementDate", "settlementPeriod", "quantity"]))
    assert invalid.count() == 0
    assert latest.count() == expected


def test_timezone_and_fractional_period_are_quarantined(spark):
    rows = [
        ("2025-01-01T00:00:00", "2025-01-01T02:00:00Z", "2025-01-01", "1", "10"),
        ("2025-01-01T00:00:00Z", "2025-01-01T02:00:00Z", "2025-01-01", "1.5", "10"),
    ]
    latest, invalid = normalize_atl(spark.createDataFrame(rows, ["startTime", "publishTime", "settlementDate", "settlementPeriod", "quantity"]))
    assert latest.count() == 0
    assert {r.quality_reason for r in invalid.collect()} == {"invalid_event_time", "invalid_settlement_period"}


class FakeMinio:
    def __init__(self):
        self.buckets = {}

    def bucket_exists(self, bucket):
        return bucket in self.buckets

    def make_bucket(self, bucket):
        self.buckets[bucket] = {}

    def get_object(self, bucket, key):
        if key not in self.buckets[bucket]:
            raise S3Error(None, "NoSuchKey", "missing", None, None, None)
        class Response(io.BytesIO):
            def release_conn(self):
                pass
        return Response(self.buckets[bucket][key])

    def put_object(self, bucket, key, stream, length, content_type):
        self.buckets[bucket][key] = stream.read(length)

    def list_objects(self, bucket, prefix, recursive):
        return [SimpleNamespace(object_name=key) for key in self.buckets[bucket] if key.startswith(prefix)]


def test_snapshot_commit_gap_and_corruption(spark, tmp_path):
    rows = [
        {"startTime": "2025-01-01T00:00:00Z", "publishTime": "2025-01-01T02:00:00Z", "settlementDate": "2025-01-01", "settlementPeriod": 1, "quantity": 10},
        {"startTime": "2025-01-01T01:00:00Z", "publishTime": "2025-01-01T02:00:00Z", "settlementDate": "2025-01-01", "settlementPeriod": 3, "quantity": 12},
        {"startTime": "2025-01-01T01:30:00Z", "publishTime": "2025-01-01T02:00:00Z", "settlementDate": "2025-01-01", "settlementPeriod": 4, "quantity": -1},
        "malformed row",
    ]
    body = json.dumps({"data": rows}).encode()
    staging = tmp_path / "stage"
    backfill(date(2025, 1, 1), date(2025, 1, 2), staging, fetcher=lambda *_: body)
    client = FakeMinio()
    publish(client, staging)
    first = build_snapshot(client, spark, tmp_path / "work")
    assert first["status"] == "stored"
    assert (first["input_rows"], first["latest_rows"], first["invalid_rows"]) == (4, 2, 2)
    assert first["gaps"][0]["missing_steps"] == 1
    files = [item for item in first["objects"] if item["bucket"] == "silver"]
    local_dir = tmp_path / "readback"
    local_dir.mkdir()
    for index, item in enumerate(files):
        (local_dir / f"{index}.parquet").write_bytes(client.buckets["silver"][item["key"]])
    readback = spark.read.parquet(str(local_dir))
    assert {"event_time_utc", "demand_mw", "payload_hash", "is_simulated"}.issubset(readback.columns)
    assert readback.count() == 2
    assert build_snapshot(client, spark, tmp_path / "work")["status"] == "existing"
    item = first["objects"][0]
    client.buckets[item["bucket"]][item["key"]] = b"corrupt"
    with pytest.raises(ValueError, match="checksum mismatch"):
        build_snapshot(client, spark, tmp_path / "work")


def test_gx_gate_prevents_publication_on_failure(spark, tmp_path, monkeypatch):
    pytest.importorskip("great_expectations")
    from energy.processing import gx_quality
    rows = [{"startTime": "2025-01-01T00:00:00Z", "publishTime": "2025-01-01T02:00:00Z", "settlementDate": "2025-01-01", "settlementPeriod": 1, "quantity": 10}]
    stage = tmp_path / "stage"
    backfill(date(2025, 1, 1), date(2025, 1, 2), stage, fetcher=lambda *_: json.dumps({"data": rows}).encode())
    client = FakeMinio()
    publish(client, stage)
    monkeypatch.setattr(gx_quality, "validate_candidate", lambda _: {"success": False, "checks": []})
    with pytest.raises(ValueError, match="Great Expectations validation failed"):
        build_snapshot(client, spark, tmp_path / "work", quality_gx=True)
    assert not any(key.endswith("manifest.json") for key in client.buckets["silver"])


def test_publish_gold_from_verified_silver_is_idempotent(spark, tmp_path):
    rows = [
        {"startTime": "2025-01-01T00:00:00Z", "publishTime": "2025-01-01T02:00:00Z", "settlementDate": "2025-01-01", "settlementPeriod": 1, "quantity": 100},
        {"startTime": "2025-01-01T00:30:00Z", "publishTime": "2025-01-01T02:00:00Z", "settlementDate": "2025-01-01", "settlementPeriod": 2, "quantity": 200},
    ]
    stage = tmp_path / "stage"
    backfill(date(2025, 1, 1), date(2025, 1, 2), stage, fetcher=lambda *_: json.dumps({"data": rows}).encode())
    client = FakeMinio()
    publish(client, stage)
    silver = build_snapshot(client, spark, tmp_path / "work")
    first = publish_gold(client, spark, silver["snapshot_id"], tmp_path / "gold-work")
    assert first["counts"] == {"hourly": 1, "daily": 1, "weekly": 1}
    assert first["status"] == "stored"
    assert publish_gold(client, spark, silver["snapshot_id"], tmp_path / "gold-work")["status"] == "existing"
    gold_object = first["objects"][0]
    client.buckets["gold"][gold_object["key"]] = b"corrupted"
    with pytest.raises(ValueError, match="Gold object checksum mismatch"):
        publish_gold(client, spark, silver["snapshot_id"], tmp_path / "gold-work")


def test_stream_microbatch_raw_first_replay_isolation_and_retry(spark, tmp_path):
    class Producer:
        def __init__(self): self.messages = []
        def produce(self, topic, key, value, on_delivery):
            self.messages.append((topic, value))
            on_delivery(None, None)
        def flush(self, timeout): return 0

    payload = {"startTime": "2025-01-01T00:00:00Z", "publishTime": "2025-01-01T02:00:00Z", "settlementDate": "2025-01-01", "settlementPeriod": 1, "quantity": 10}
    invalid = {**payload, "quantity": -1}
    encoded = lambda row, mode: json.dumps(event(row, mode)).encode()
    data = [("t", 0, 1, encoded(payload, "polling")), ("t", 0, 2, encoded(payload, "replay")), ("t", 0, 3, encoded(invalid, "polling")), ("t", 0, 4, b"bad")]
    batch = spark.createDataFrame(data, ["topic", "partition", "offset", "value"])
    client = FakeMinio()
    for name in ("bronze", "silver", "quarantine"):
        client.make_bucket(name)
    producer = Producer()
    process_batch(batch, 0, client=client, producer=producer, epoch="test", hot_root=tmp_path)
    assert len(client.buckets["bronze"]) == 7
    assert any("/real/valid/" in key for key in client.buckets["silver"])
    assert any("/replay/valid/" in key for key in client.buckets["silver"])
    assert len(client.buckets["quarantine"]) == 2
    assert len(list((tmp_path / "real").glob("*.jsonl"))) == 1
    assert len(list((tmp_path / "replay").glob("*.jsonl"))) == 1
    before = {name: dict(objects) for name, objects in client.buckets.items()}
    process_batch(batch, 0, client=client, producer=producer, epoch="test", hot_root=tmp_path)
    assert client.buckets == before
    assert len(producer.messages) == 4  # DLQ is at-least-once, including retries.
    restored = tmp_path / "restored"
    assert restore(client, restored) == {"restored": 2, "existing": 0, "legacy_markers": 0}
    assert restore(client, restored)["existing"] == 2
    hot_key = next(key for key in client.buckets["bronze"] if key.startswith("structured/watermark-input/"))
    client.buckets["bronze"][hot_key] = b"corrupt"
    with pytest.raises(ValueError, match="checksum mismatch"):
        restore(client, tmp_path / "other")


def test_watermark_deduplicates_revisions_and_recovers_after_restart(spark, tmp_path):
    source, out, checkpoint = (tmp_path / name for name in ("source", "out", "checkpoint"))
    query = start_query(spark, source, out, checkpoint, mode="real", hours=24, trigger_seconds=1)
    def item(when, digest, simulated=False):
        return {"dataset_id": "ATL", "event_time_utc": when, "payload_hash": digest, "is_simulated": simulated, "source": "replay" if simulated else "rest", "schema_version": "1", "demand_mw": 10.0}
    def put(name, records):
        (source / name).write_text("\n".join(json.dumps(record) for record in records) + "\n")
    try:
        first = item("2025-01-01T00:00:00Z", "same")
        revision = item("2025-01-01T00:00:00Z", "new-revision")
        latest = item("2025-01-03T00:00:00Z", "latest")
        put("one.json", [first, first, revision, latest, item("2025-01-03T00:00:00Z", "replay", True)])
        query.processAllAvailable()
        # This different revision is older than the watermark after batch one.
        put("two.json", [item("2025-01-01T00:00:00Z", "late"), latest, item("2025-01-03T00:30:00Z", "next")])
        query.processAllAvailable()
        progress = query.recentProgress
        assert sum(operator.get("numRowsDroppedByWatermark", 0) for p in progress for operator in p.get("stateOperators", [])) >= 1
    finally:
        query.stop()
    data = spark.read.parquet(str(out)).select("payload_hash", "is_simulated").collect()
    assert {row.payload_hash for row in data} == {"same", "new-revision", "latest", "next"}
    assert len(data) == 4 and all(not row.is_simulated for row in data)
    restarted = start_query(spark, source, out, checkpoint, mode="real", hours=24, trigger_seconds=1)
    try:
        restarted.processAllAvailable()
    finally:
        restarted.stop()
    assert spark.read.parquet(str(out)).count() == 4


def test_reconcile_committed_late_revisions_deduplicates_and_excludes_replay(spark, tmp_path):
    class Producer:
        def produce(self, topic, key, value, on_delivery): on_delivery(None, None)
        def flush(self, timeout): return 0

    base = {"startTime": "2025-01-01T00:00:00Z", "publishTime": "2025-01-01T01:00:00Z", "settlementDate": "2025-01-01", "settlementPeriod": 1, "quantity": 10}
    newer = {**base, "publishTime": "2025-01-01T03:00:00Z", "quantity": 12}
    late_old = {**base, "publishTime": "2025-01-01T02:00:00Z", "quantity": 11}
    replay = {**base, "publishTime": "2025-01-01T04:00:00Z", "quantity": 999}
    stage = tmp_path / "stage"
    backfill(date(2025, 1, 1), date(2025, 1, 2), stage, fetcher=lambda *_: json.dumps({"data": [base]}).encode())
    client = FakeMinio()
    publish(client, stage)
    for name in ("silver", "quarantine"):
        client.make_bucket(name)
    def item(offset, payload, mode):
        return ("topic", 0, offset, json.dumps(event(payload, mode)).encode())
    # Newer first, followed by an older correction and an exact duplicate.
    rows = [item(0, newer, "polling"), item(1, late_old, "polling"), item(2, newer, "polling"), item(3, replay, "replay")]
    batch = spark.createDataFrame(rows, ["topic", "partition", "offset", "value"])
    process_batch(batch, 0, client=client, producer=Producer(), epoch="test")
    marker_key = next(key for key in client.buckets["bronze"] if key.startswith("structured/commits/"))
    marker = client.buckets["bronze"].pop(marker_key)
    before = build_snapshot(client, spark, tmp_path / "work", include_stream=True)
    assert before["stream_rows"] == 0 and before["latest_rows"] == 1
    client.buckets["bronze"][marker_key] = marker
    after = build_snapshot(client, spark, tmp_path / "work", include_stream=True)
    assert (after["stream_rows"], after["input_rows"], after["latest_rows"]) == (3, 4, 1)
    assert after["snapshot_id"] != before["snapshot_id"]
    local = tmp_path / "reconciled"
    local.mkdir()
    for index, item in enumerate(row for row in after["objects"] if row["bucket"] == "silver"):
        (local / f"{index}.parquet").write_bytes(client.buckets["silver"][item["key"]])
    result = spark.read.parquet(str(local)).select("demand_mw", "is_simulated").collect()
    assert [(row.demand_mw, row.is_simulated) for row in result] == [(12.0, False)]
    assert build_snapshot(client, spark, tmp_path / "work", include_stream=True)["status"] == "existing"
    marker_obj = json.loads(marker)
    staged_key = marker_obj["real_objects"][0]["key"]
    client.buckets["silver"][staged_key] = b"corrupted"
    marker_obj["test_changed_manifest"] = True
    client.buckets["bronze"][marker_key] = json.dumps(marker_obj).encode()
    with pytest.raises(ValueError, match="stream staging checksum mismatch"):
        build_snapshot(client, spark, tmp_path / "work", include_stream=True)


def test_late_after_watermark_is_retained_for_batch_reconciliation(spark, tmp_path):
    class Producer:
        def produce(self, topic, key, value, on_delivery): on_delivery(None, None)
        def flush(self, timeout): return 0

    base = {"startTime": "2025-01-01T00:00:00Z", "publishTime": "2025-01-01T01:00:00Z", "settlementDate": "2025-01-01", "settlementPeriod": 1, "quantity": 10}
    future = {"startTime": "2025-01-03T00:00:00Z", "publishTime": "2025-01-03T01:00:00Z", "settlementDate": "2025-01-03", "settlementPeriod": 1, "quantity": 20}
    late = {**base, "publishTime": "2025-01-04T01:00:00Z", "quantity": 12}
    stage, hot = tmp_path / "stage", tmp_path / "hot"
    backfill(date(2025, 1, 1), date(2025, 1, 2), stage, fetcher=lambda *_: json.dumps({"data": [base]}).encode())
    client = FakeMinio()
    publish(client, stage)
    for name in ("silver", "quarantine"):
        client.make_bucket(name)
    def frame(rows):
        return spark.createDataFrame([("topic", 0, offset, json.dumps(event(payload, "polling")).encode()) for offset, payload in rows], ["topic", "partition", "offset", "value"])
    query = start_query(spark, hot / "real", tmp_path / "out", tmp_path / "checkpoint", mode="real", hours=24, trigger_seconds=1)
    try:
        process_batch(frame([(0, base), (1, future)]), 0, client=client, producer=Producer(), epoch="late", hot_root=hot)
        query.processAllAvailable()
        process_batch(frame([(2, late)]), 1, client=client, producer=Producer(), epoch="late", hot_root=hot)
        query.processAllAvailable()
        dropped = sum(op.get("numRowsDroppedByWatermark", 0) for p in query.recentProgress for op in p.get("stateOperators", []))
        assert dropped >= 1
    finally:
        query.stop()
    hot_values = [row.demand_mw for row in spark.read.parquet(str(tmp_path / "out")).collect()]
    assert 12.0 not in hot_values
    snapshot = build_snapshot(client, spark, tmp_path / "work", include_stream=True)
    assert snapshot["stream_rows"] == 3
    local = tmp_path / "canonical"
    local.mkdir()
    for index, obj in enumerate(item for item in snapshot["objects"] if item["bucket"] == "silver"):
        (local / f"{index}.parquet").write_bytes(client.buckets["silver"][obj["key"]])
    values = {row.demand_mw for row in spark.read.parquet(str(local)).select("demand_mw").collect()}
    assert values == {12.0, 20.0}
