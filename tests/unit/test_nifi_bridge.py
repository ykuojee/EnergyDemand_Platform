"""Unit tests use synthetic fixtures and never contact Kafka or Elexon."""
import base64
import json

import pytest

from energy.ingestion.nifi_bridge import parse_response, process_response


class Message:
    def __init__(self, value): self._value = value
    def value(self): return self._value
    def topic(self): return "energy.elexon.responses.v1"
    def partition(self): return 0
    def offset(self): return 4


class Producer:
    def __init__(self, error=None): self.items, self.error = [], error
    def produce(self, topic, key, value, on_delivery):
        self.items.append((topic, key, json.loads(value)))
        on_delivery(self.error, None)
    def flush(self, timeout): return 0


def test_valid_response_uses_existing_contract():
    raw = json.dumps({"metadata": {"datasets": ["ATL"]}, "data": [{"startTime": "2025-01-01T00:00:00Z", "quantity": 5}]}).encode()
    producer = Producer()
    assert process_response(Message(raw), producer) == {"status": "published", "published": 1}
    from energy.processing.structured_stream import decode_envelope
    assert decode_envelope(json.dumps(producer.items[0][2]))["is_simulated"] is False


@pytest.mark.parametrize("raw", [b"not-json", b'{"data": [{"startTime": "valid"}, {}]}', b'{"metadata":{"datasets":["OTHER"]},"data":[]}'])
def test_invalid_response_goes_to_dlq_without_partial_output(raw):
    producer = Producer()
    assert process_response(Message(raw), producer)["status"] == "quarantined"
    assert len(producer.items) == 1
    assert producer.items[0][0] == "energy.demand.dlq.v1"
    assert base64.b64decode(producer.items[0][2]["raw_base64"]) == raw


def test_delivery_error_propagates_for_offset_safety():
    raw = b'{"data":[{"startTime":"2025-01-01T00:00:00Z"}]}'
    with pytest.raises(RuntimeError, match="delivery"):
        process_response(Message(raw), Producer("Kafka unavailable"))


@pytest.mark.parametrize("error,commits", [(None, 1), ("Kafka unavailable", 0)])
def test_main_commits_only_after_acknowledgement(monkeypatch, error, commits):
    from energy.ingestion import nifi_bridge

    class KafkaMessage(Message):
        def error(self): return None

    class Consumer:
        def __init__(self): self.commits = 0
        def subscribe(self, topics): pass
        def poll(self, timeout): return KafkaMessage(b'{"data":[{"startTime":"2025-01-01T00:00:00Z"}]}')
        def commit(self, **kwargs): self.commits += 1
        def close(self): pass

    consumer = Consumer()
    monkeypatch.setattr(nifi_bridge, "ensure_topics", lambda _: None)
    monkeypatch.setattr(nifi_bridge, "ensure_response_topic", lambda _: None)
    monkeypatch.setattr(nifi_bridge, "Minio", lambda *args, **kwargs: type("Client", (), {"bucket_exists": lambda self, name: True})())
    monkeypatch.setattr(nifi_bridge, "persist_response", lambda *args: None)
    monkeypatch.setattr(nifi_bridge, "Consumer", lambda _: consumer)
    monkeypatch.setattr(nifi_bridge, "Producer", lambda _: Producer(error))
    monkeypatch.setattr("sys.argv", ["nifi_bridge", "--once"])
    if error:
        with pytest.raises(RuntimeError, match="delivery"):
            nifi_bridge.main()
    else:
        nifi_bridge.main()
    assert consumer.commits == commits


def test_raw_response_is_saved_exactly_before_processing(monkeypatch):
    from energy.ingestion import nifi_bridge
    calls = []
    monkeypatch.setattr(nifi_bridge, "put_immutable", lambda client, bucket, key, raw: calls.append((bucket, key, raw)))
    raw = b'{"data": []}\n'
    nifi_bridge.persist_response(object(), Message(raw), "local-v1")
    assert calls == [("bronze", "nifi/responses/local-v1/energy.elexon.responses.v1/0/4.bin", raw)]


def test_invalid_epoch_cannot_write(monkeypatch):
    from energy.ingestion import nifi_bridge
    monkeypatch.setattr(nifi_bridge, "put_immutable", lambda *args: pytest.fail("unexpected write"))
    with pytest.raises(ValueError, match="epoch"):
        nifi_bridge.persist_response(object(), Message(b"{}"), "../invalid")


def test_bronze_failure_prevents_kafka_commit(monkeypatch):
    from energy.ingestion import nifi_bridge
    class KafkaMessage(Message):
        def error(self): return None
    class Consumer:
        commits = 0
        def subscribe(self, topics): pass
        def poll(self, timeout): return KafkaMessage(b'{"data":[]}')
        def commit(self, **kwargs): self.commits += 1
        def close(self): pass
    consumer = Consumer()
    monkeypatch.setattr(nifi_bridge, "ensure_topics", lambda _: None)
    monkeypatch.setattr(nifi_bridge, "ensure_response_topic", lambda _: None)
    monkeypatch.setattr(nifi_bridge, "Consumer", lambda _: consumer)
    monkeypatch.setattr(nifi_bridge, "Producer", lambda _: Producer())
    monkeypatch.setattr(nifi_bridge, "Minio", lambda *args, **kwargs: type("Client", (), {"bucket_exists": lambda self, name: True})())
    def fail(*args): raise RuntimeError("Bronze unavailable")
    monkeypatch.setattr(nifi_bridge, "persist_response", fail)
    monkeypatch.setattr("sys.argv", ["nifi_bridge", "--once"])
    with pytest.raises(RuntimeError, match="Bronze unavailable"):
        nifi_bridge.main()
    assert consumer.commits == 0
