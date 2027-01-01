import json
from datetime import datetime, timezone

import pytest

from energy.ingestion.kafka_sink import persist_message
from energy.ingestion.stream import event, publish_rows, send


class Producer:
    def __init__(self, failure=None):
        self.items = []
        self.failure = failure

    def produce(self, topic, key, value, on_delivery):
        self.items.append((topic, key, value))
        on_delivery(self.failure, None)

    def flush(self, timeout):
        return 0


class Message:
    def __init__(self, value):
        self.data = value
    def value(self): return self.data
    def topic(self): return "energy.demand.raw.v1"
    def partition(self): return 0
    def offset(self): return 7


def test_replay_is_marked_and_version_hash_stable():
    row = {"startTime": "2025-01-01T00:00:00Z", "quantity": 12}
    first = event(row, "replay", datetime(2025, 1, 1, tzinfo=timezone.utc))
    second = event(row, "polling")
    assert first["is_simulated"] and not second["is_simulated"]
    assert first["payload_hash"] == second["payload_hash"]
    producer = Producer()
    assert publish_rows(producer, [row], "replay") == 1
    assert json.loads(producer.items[0][2])["source"] == "replay"


def test_delivery_errors_fail():
    with pytest.raises(RuntimeError):
        send(Producer("unavailable"), "topic", "key", {})

    class PendingProducer(Producer):
        def flush(self, timeout): return 1

    with pytest.raises(RuntimeError):
        send(PendingProducer(), "topic", "key", {}, timeout=1)


def test_invalid_messages_are_published_to_dlq():
    producer = Producer()
    assert persist_message(None, producer, Message(b"bad json")) == "dlq"
    assert producer.items[0][0] == "energy.demand.dlq.v1"
    assert json.loads(producer.items[0][2])["reason"] == "invalid_envelope"


def test_invalid_dlq_delivery_does_not_succeed():
    with pytest.raises(RuntimeError):
        persist_message(None, Producer("unavailable"), Message(b"bad json"))
