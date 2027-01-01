"""Guard tests use no network and do not publish real data."""
import pytest

pytest.importorskip("delta")
from energy.processing import delta_gold


def test_unapproved_snapshot_never_reads_or_publishes(tmp_path, monkeypatch):
    class Client:
        def bucket_exists(self, name):
            return True

    class Spark:
        @property
        def read(self):
            pytest.fail("unapproved snapshot must not be read or published")

    monkeypatch.setattr(delta_gold, "fetch_silver", lambda *args: (b"{}", {"great_expectations": {"success": False}}))
    with pytest.raises(ValueError, match="Great Expectations"):
        delta_gold.publish_delta_gold(Client(), Spark(), "a" * 64, tmp_path)


def test_missing_bucket_is_rejected(tmp_path):
    class Client:
        def bucket_exists(self, name):
            return False

    with pytest.raises(ValueError, match="bucket does not exist"):
        delta_gold.publish_delta_gold(Client(), None, "a" * 64, tmp_path)
