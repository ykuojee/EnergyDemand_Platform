"""Validate publication guards without a network service or Spark session."""
import pytest

pytest.importorskip("delta")
from energy.processing import delta_silver


def test_rejects_source_without_gx_before_writing(tmp_path, monkeypatch):
    class Client:
        def bucket_exists(self, name):
            return True

    class Spark:
        @property
        def read(self):
            pytest.fail("unapproved snapshot must not be read or published")

    monkeypatch.setattr(delta_silver, "fetch_silver", lambda *args: (b"{}", {"great_expectations": {"success": False}}))
    with pytest.raises(ValueError, match="Great Expectations"):
        delta_silver.publish_delta_silver(Client(), Spark(), "a" * 64, tmp_path)


def test_rejects_missing_target_bucket(tmp_path):
    class Client:
        def bucket_exists(self, name):
            return False

    with pytest.raises(ValueError, match="bucket does not exist"):
        delta_silver.publish_delta_silver(Client(), None, "a" * 64, tmp_path)
