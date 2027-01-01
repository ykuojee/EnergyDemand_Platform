"""Gold publication rejects missing quality approval before writing."""
import json
import pytest

pytest.importorskip("delta")
from energy.processing import delta_chain_gold


def test_rejects_unapproved_silver(monkeypatch):
    run = "a" * 64
    manifest = {"run_id": run, "status": "stored_and_verified", "great_expectations": {"success": False}}
    monkeypatch.setattr(delta_chain_gold, "read_object", lambda *args: json.dumps(manifest).encode())
    with pytest.raises(ValueError, match="not quality-approved"):
        delta_chain_gold.publish_gold(object(), None, run, "b" * 64)


def test_rejects_unsafe_ids():
    with pytest.raises(ValueError, match="SHA-256"):
        delta_chain_gold.publish_gold(object(), None, "../wrong", "b" * 64)
