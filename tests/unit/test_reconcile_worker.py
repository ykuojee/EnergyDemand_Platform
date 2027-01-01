import io
import json
from types import SimpleNamespace

import pytest
from minio.error import S3Error

from energy.processing import reconcile_worker as worker


class Response(io.BytesIO):
    def release_conn(self):
        pass


class Client:
    def __init__(self):
        self.objects = {("bronze", "atl/manifests/one.json"): b'{}'}

    def list_objects(self, bucket, prefix, recursive):
        return [SimpleNamespace(object_name=key) for b, key in self.objects if b == bucket and key.startswith(prefix)]

    def get_object(self, bucket, key):
        if (bucket, key) not in self.objects:
            raise S3Error(None, "NoSuchKey", "missing", None, None, None)
        return Response(self.objects[(bucket, key)])


def test_change_detection_and_failed_run_does_not_advance(monkeypatch, tmp_path):
    client, calls = Client(), []
    def build(client, spark, workdir, *, include_stream):
        calls.append(include_stream)
        snapshot = {"snapshot_id": str(len(calls)) * 64, "status": "stored", "latest_rows": 1, "stream_rows": 0}
        client.objects[("silver", f"atl/snapshots/{snapshot['snapshot_id']}/manifest.json")] = json.dumps(snapshot).encode()
        return snapshot
    monkeypatch.setattr(worker.snapshot_module, "build_snapshot", build)
    args = (client, None, tmp_path / "work", tmp_path / "state.json", tmp_path / "lock")
    assert worker.reconcile_once(*args)["status"] == "stored"
    assert worker.reconcile_once(*args)["status"] == "unchanged"
    assert calls == [True]
    client.objects[("bronze", "structured/commits/e/replay.json")] = b'{"real_objects":[]}'
    assert worker.reconcile_once(*args)["status"] == "unchanged"
    client.objects[("bronze", "structured/commits/e/0.json")] = b'{"real_objects":[{"key":"real"}]}'
    saved = (tmp_path / "state.json").read_bytes()
    def fail(*a, **kw):
        raise RuntimeError("failure")
    monkeypatch.setattr(worker.snapshot_module, "build_snapshot", fail)
    with pytest.raises(RuntimeError):
        worker.reconcile_once(*args)
    assert (tmp_path / "state.json").read_bytes() == saved
    monkeypatch.setattr(worker.snapshot_module, "build_snapshot", build)
    assert worker.reconcile_once(*args)["status"] == "stored"
    assert worker.reconcile_once(*args)["status"] == "unchanged"
    assert calls == [True, True]


def test_missing_published_manifest_triggers_rebuild(monkeypatch, tmp_path):
    client = Client()
    calls = []
    def build(client, spark, workdir, *, include_stream):
        calls.append(1)
        return {"snapshot_id": "a" * 64, "status": "stored", "latest_rows": 0, "stream_rows": 0}
    monkeypatch.setattr(worker.snapshot_module, "build_snapshot", build)
    args = (client, None, tmp_path / "work", tmp_path / "state.json", tmp_path / "lock")
    worker.reconcile_once(*args)
    worker.reconcile_once(*args)
    assert len(calls) == 2
