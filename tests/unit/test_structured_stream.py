import json

import pytest

from energy.ingestion.stream import event
from energy.processing.structured_stream import decode_envelope, key_for


def test_envelope_identity_and_simulation():
    envelope = event({"startTime": "2025-01-01T00:00:00Z", "quantity": 1}, "replay")
    assert decode_envelope(json.dumps(envelope).encode())["is_simulated"] is True
    envelope["payload"]["quantity"] = 2
    with pytest.raises(ValueError, match="hash"):
        decode_envelope(json.dumps(envelope).encode())


def test_routing_rejects_wrong_types_and_unsafe_epoch():
    envelope = event({"startTime": "2025-01-01T00:00:00Z"}, "replay")
    envelope["is_simulated"] = 1
    with pytest.raises(ValueError):
        decode_envelope(json.dumps(envelope).encode())
    with pytest.raises(ValueError):
        key_for("../unsafe", "topic", 0, 0)
