"""Offline guards for bounded recovery and publication failures."""
from unittest.mock import MagicMock
import pytest

pytest.importorskip("delta")
from energy.processing import delta_publication


def test_existing_delta_is_verified_without_rewrite(monkeypatch):
    client, spark, frame = MagicMock(), MagicMock(), MagicMock()
    checks = []
    monkeypatch.setattr(delta_publication.DeltaTable, "isDeltaTable", lambda *args: True)
    monkeypatch.setattr(delta_publication, "require_equal", lambda left, right, message: checks.append((left, right)))
    assert delta_publication.write_or_verify_table(client, spark, "bucket", "prefix/table", frame, "Silver") is True
    frame.write.format.assert_not_called()
    assert len(checks) == 1


def test_partial_objects_are_not_deleted_or_overwritten(monkeypatch):
    client, spark, frame = MagicMock(), MagicMock(), MagicMock()
    client.list_objects.return_value = iter([object()])
    monkeypatch.setattr(delta_publication.DeltaTable, "isDeltaTable", lambda *args: False)
    with pytest.raises(ValueError, match="incomplete"):
        delta_publication.write_or_verify_table(client, spark, "bucket", "prefix/table", frame, "Silver")
    frame.write.format.assert_not_called()
    client.remove_object.assert_not_called()


def test_mismatched_existing_table_is_rejected(monkeypatch):
    client, spark, frame = MagicMock(), MagicMock(), MagicMock()
    monkeypatch.setattr(delta_publication.DeltaTable, "isDeltaTable", lambda *args: True)
    def fail(*args): raise ValueError("data differs")
    monkeypatch.setattr(delta_publication, "require_equal", fail)
    with pytest.raises(ValueError, match="data differs"):
        delta_publication.write_or_verify_table(client, spark, "bucket", "prefix/table", frame, "Silver")
