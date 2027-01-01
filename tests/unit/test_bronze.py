import io
import json
from pathlib import Path

import pytest
from minio.error import S3Error

from energy.ingestion.backfill import backfill
from energy.ingestion.bronze import publish


class Response(io.BytesIO):
    def release_conn(self):
        pass


class FakeMinio:
    def __init__(self):
        self.objects = {}
        self.bucket = False

    def bucket_exists(self, bucket):
        return self.bucket

    def make_bucket(self, bucket):
        self.bucket = True

    def get_object(self, bucket, key):
        if key not in self.objects:
            raise S3Error(None, "NoSuchKey", "missing", None, None, None)
        return Response(self.objects[key])

    def put_object(self, bucket, key, stream, length, content_type):
        self.objects[key] = stream.read(length)


def test_publish_idempotent_and_detects_conflicts(tmp_path):
    from datetime import date
    backfill(date(2025, 1, 1), date(2025, 1, 2), tmp_path, fetcher=lambda *_: b'{"data":[]}')
    client = FakeMinio()
    assert publish(client, tmp_path)[0]["status"] == "stored"
    assert publish(client, tmp_path)[0]["status"] == "existing"
    raw_key = next(key for key in client.objects if "/raw/" in key)
    client.objects[raw_key] = b"corrupted"
    with pytest.raises(ValueError, match="immutable object conflict"):
        publish(client, tmp_path)


def test_manifest_checksum_prevents_publication(tmp_path):
    from datetime import date
    backfill(date(2025, 1, 1), date(2025, 1, 2), tmp_path, fetcher=lambda *_: b'{"data":[]}')
    manifest = next((tmp_path / "manifests").rglob("*.json"))
    raw = tmp_path / json.loads(manifest.read_text())["raw_path"]
    raw.write_bytes(b"corrupted")
    client = FakeMinio()
    with pytest.raises(ValueError, match="checksum mismatch"):
        publish(client, tmp_path)
    assert not client.objects


def test_identical_response_with_different_ingestion_time_keeps_both_receipts(tmp_path):
    from datetime import date
    backfill(date(2025, 1, 1), date(2025, 1, 2), tmp_path, fetcher=lambda *_: b'{"data":[]}')
    path = next((tmp_path / "manifests").rglob("*.json"))
    client = FakeMinio()
    assert publish(client, tmp_path)[0]["status"] == "stored"
    original = json.loads(path.read_text())
    second = {**original, "ingested_at_utc": "2025-02-01T00:00:00+00:00"}
    path.write_text(json.dumps(second))
    assert publish(client, tmp_path)[0]["status"] == "existing"
    assert len([key for key in client.objects if "/receipts/" in key]) == 2
    manifest_key = next(key for key in client.objects if "/manifests/" in key)
    assert json.loads(client.objects[manifest_key])["ingested_at_utc"] == original["ingested_at_utc"]
    path.write_text(json.dumps({**second, "row_count": 1}))
    with pytest.raises(ValueError, match="manifest conflict"):
        publish(client, tmp_path)
