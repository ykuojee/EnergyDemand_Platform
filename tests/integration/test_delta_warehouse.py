"""Offline checks for Delta warehouse lineage validation."""
import pytest

pytest.importorskip("delta")
from energy.warehouse.delta_loader import load_delta


def test_invalid_lineage_path_is_rejected_before_read():
    with pytest.raises(ValueError, match="Gold prefix"):
        load_delta(None, None, None, "a" * 64, "s3a://delta-lake/gold/from-bronze/../other/")


def test_invalid_run_id_is_rejected_before_read():
    with pytest.raises(ValueError, match="Silver run"):
        load_delta(None, None, None, "../unsafe", "anything")
