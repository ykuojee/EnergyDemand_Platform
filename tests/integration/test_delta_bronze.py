"""Synthetic fixtures test raw preservation and batch integrity offline."""
import hashlib
import json
from types import SimpleNamespace

import pytest

pytest.importorskip("delta")
from energy.processing import delta_bronze


class Store:
    def __init__(self, objects): self.objects = objects
    def list_objects(self, bucket, prefix, recursive):
        return [SimpleNamespace(object_name=k) for k in self.objects if k.startswith(prefix)]


def test_captures_exact_bytes_and_tombstone_marker(monkeypatch):
    raw = b'{"data":[]}'
    manifest = json.dumps({"raw_path": "raw/response.json", "sha256": hashlib.sha256(raw).hexdigest(), "ingested_at_utc": "2025-01-01T00:00:00Z"}).encode()
    objects = {"atl/manifests/a.json": manifest, "atl/raw/response.json": raw,
               "structured/raw/epoch/topic/0/1.json": b'\xff\x00',
               "structured/tombstones/epoch/topic/0/1.json": b'{}',
               "nifi/responses/epoch/topic/0/3.bin": b'{"data": []}\n'}
    store = Store(objects)
    monkeypatch.setattr(delta_bronze, "read_object", lambda c, b, k: c.objects[k])
    records = delta_bronze.collect_raw(store)
    assert len(records) == 3
    assert records[0][3] == manifest and records[0][-1] == raw
    assert records[1][-1] == b'\xff\x00' and records[1][6] is True
    assert records[2][0] == "nifi_response" and records[2][-1] == b'{"data": []}\n'
    assert delta_bronze.snapshot_id(records) == delta_bronze.snapshot_id(records)
    changed = records[:1] + [(*records[1][:-2], "0" * 64, records[1][-1])] + records[2:]
    assert delta_bronze.snapshot_id(records) != delta_bronze.snapshot_id(changed)


def test_rejects_batch_checksum_mismatch(monkeypatch):
    manifest = json.dumps({"raw_path": "raw/response.json", "sha256": "0" * 64}).encode()
    store = Store({"atl/manifests/a.json": manifest, "atl/raw/response.json": b"actual"})
    monkeypatch.setattr(delta_bronze, "read_object", lambda c, b, k: c.objects[k])
    with pytest.raises(ValueError, match="checksum"):
        delta_bronze.collect_raw(store)


def test_missing_bucket_stops_before_source_read():
    class Client:
        def bucket_exists(self, bucket): return False
    with pytest.raises(ValueError, match="bucket does not exist"):
        delta_bronze.publish_delta_bronze(Client(), None)


def test_commits_capture_verified_evidence(monkeypatch):
    evidence_key = "structured/staging/real/valid/epoch/topic/0/1.json"
    staged = b'{"dataset_id":"ATL"}'
    marker = json.dumps({"real_objects": [{"key": evidence_key, "sha256": hashlib.sha256(staged).hexdigest()}]}).encode()
    store = Store({"structured/commits/epoch/0.json": marker, evidence_key: staged})
    monkeypatch.setattr(delta_bronze, "read_object", lambda c, b, k: c.objects[k])
    records = delta_bronze.collect_raw(store)
    assert [(r[0], r[-1]) for r in records] == [("stream_commit", marker), ("stream_valid_evidence", staged)]
    store.objects[evidence_key] = b"changed"
    with pytest.raises(ValueError, match="evidence checksum"):
        delta_bronze.collect_raw(store)
