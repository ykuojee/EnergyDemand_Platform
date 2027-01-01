"""Offline checkpoint and committed-input boundary tests."""
import io
import json
from types import SimpleNamespace

import pytest

from energy.processing import delta_worker as worker


class Response(io.BytesIO):
    def release_conn(self):
        pass


class Client:
    def __init__(self):
        self.objects = {("bronze", "atl/manifests/one.json"): b"{}"}

    def list_objects(self, bucket, prefix="", recursive=False, **kwargs):
        return [SimpleNamespace(object_name=key) for b, key in self.objects
                if b == bucket and key.startswith(prefix)]

    def get_object(self, bucket, key):
        return Response(self.objects[bucket, key])


def delivered():
    return {"status": "success", "bronze_snapshot_id": "a" * 64,
            "reference_snapshot_id": "b" * 64, "silver_run_id": "c" * 64,
            "gold_prefix": "s3a://delta-lake/gold/test/", "warehouse_run_id": "run-1",
            "silver_rows": 10}


def test_frozen_view_excludes_later_commits_but_delegates_other_reads():
    client = Client()
    view = worker.FrozenInputs(client)
    key = "structured/commits/real.json"
    client.objects["bronze", key] = b'{"real_objects":[{"key":"real"}]}'
    client.objects["bronze", "structured/raw/new.json"] = b"raw"
    assert list(view.list_objects("bronze", prefix="structured/commits/", recursive=True)) == []
    assert len(list(view.list_objects("bronze", prefix="structured/raw/", recursive=True))) == 1
    assert worker.pipeline_fingerprint(view) != worker.pipeline_fingerprint(worker.FrozenInputs(client))


def test_failure_keeps_previous_checkpoint_and_retries(tmp_path):
    client = Client()
    state = tmp_path / "state.json"
    saved = b'{"fingerprint":"old"}\n'
    state.write_bytes(saved)

    def fail(view):
        raise RuntimeError("failure after an intermediate publication")

    with pytest.raises(RuntimeError):
        worker.run_once(client, state, fail, lambda _: False)
    assert state.read_bytes() == saved
    result = worker.run_once(client, state, lambda _: delivered(), lambda _: False)
    assert result["status"] == "success"
    assert json.loads(state.read_text())["warehouse_run_id"] == "run-1"
    assert worker.run_once(client, state, lambda _: pytest.fail("unchanged"), lambda _: True)["status"] == "unchanged"


def test_new_commit_during_delivery_is_processed_next_cycle(tmp_path):
    client, state, calls = Client(), tmp_path / "state.json", []

    def process(view):
        calls.append(1)
        client.objects["bronze", "structured/commits/new.json"] = b'{"real_objects":[{"key":"real"}]}'
        return delivered()

    first = worker.run_once(client, state, process, lambda _: True)
    second = worker.run_once(client, state, process, lambda _: True)
    assert len(calls) == 2
    assert first["fingerprint"] != second["fingerprint"]
    client.objects["bronze", "structured/commits/replay.json"] = b'{"real_objects":[]}'
    assert worker.run_once(client, state, lambda _: pytest.fail("replay-only"), lambda _: True)["status"] == "unchanged"


def test_external_warehouse_change_forces_delivery_and_failed_result_not_saved(tmp_path):
    client, state = Client(), tmp_path / "state.json"
    worker.run_once(client, state, lambda _: delivered(), lambda _: False)
    saved = state.read_bytes()
    with pytest.raises(ValueError, match="verified delivery"):
        worker.run_once(client, state, lambda _: {"status": "failed"}, lambda _: False)
    assert state.read_bytes() == saved
    calls = []
    worker.run_once(client, state, lambda _: (calls.append(1) or delivered()), lambda _: False)
    assert calls == [1]
