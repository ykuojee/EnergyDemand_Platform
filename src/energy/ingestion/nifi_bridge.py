"""Convert NiFi Elexon response messages to the established ATL Kafka envelope.

Offsets are committed only after every output acknowledgement. Retries can
duplicate already-delivered records, so downstream must be idempotent.
"""
import argparse
import base64
import json
import os

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaError, KafkaException
from minio import Minio

from energy.ingestion.bronze import put_immutable
from energy.ingestion.stream import DLQ_TOPIC, RAW_TOPIC, ensure_topics, event, send

RESPONSE_TOPIC = "energy.elexon.responses.v1"


def persist_response(client, message, epoch):
    """Store the exact Kafka value before parsing or advancing its offset."""
    if not epoch or any(c not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-" for c in epoch):
        raise ValueError("invalid NiFi response epoch")
    if message.topic() != RESPONSE_TOPIC or message.partition() < 0 or message.offset() < 0:
        raise ValueError("invalid NiFi response coordinates")
    suffix = f"{epoch}/{message.topic()}/{message.partition()}/{message.offset()}.bin"
    raw = message.value()
    put_immutable(client, "bronze", "nifi/responses/" + suffix, raw if raw is not None else b"")
    if raw is None:
        put_immutable(client, "bronze", "nifi/tombstones/" + suffix, b'{"is_tombstone":true}')


def ensure_response_topic(bootstrap):
    admin = AdminClient({"bootstrap.servers": bootstrap})
    future = admin.create_topics([NewTopic(RESPONSE_TOPIC, 1, 1)], request_timeout=30)[RESPONSE_TOPIC]
    try:
        future.result()
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise


def parse_response(raw):
    payload = json.loads(raw)
    if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
        raise ValueError("unexpected Elexon response")
    metadata = payload.get("metadata", {})
    if not isinstance(metadata, dict):
        raise ValueError("invalid Elexon metadata")
    datasets = metadata.get("datasets")
    if datasets is not None and (not isinstance(datasets, list) or "ATL" not in datasets):
        raise ValueError("unexpected dataset")
    # Validate every item before publishing any: reject a partly malformed batch.
    return [event(row, "polling") for row in payload["data"]]


def process_response(message, producer):
    raw = message.value()
    try:
        if raw is None:
            raise ValueError("empty Kafka payload")
        records = parse_response(raw)
    except (ValueError, TypeError, UnicodeDecodeError):
        failure = {"reason": "invalid_nifi_response", "topic": message.topic(),
                   "partition": message.partition(), "offset": message.offset(),
                   "raw_base64": base64.b64encode(raw or b"").decode("ascii")}
        send(producer, DLQ_TOPIC, f"{message.topic()}|{message.partition()}|{message.offset()}", failure)
        return {"status": "quarantined", "published": 0}
    for record in records:
        send(producer, RAW_TOPIC, "ATL|" + record["event_time_utc"], record)
    return {"status": "published", "published": len(records)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true", help="process one received response")
    args = parser.parse_args()
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092")
    ensure_topics(bootstrap)
    ensure_response_topic(bootstrap)
    producer = Producer({"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True})
    client = Minio(os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://"),
                   access_key=os.getenv("MINIO_ROOT_USER", "energy_local"),
                   secret_key=os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me"), secure=False)
    if not client.bucket_exists("bronze"):
        raise ValueError("Bronze bucket does not exist; initialize the platform first")
    epoch = os.getenv("NIFI_RESPONSE_EPOCH", "local-v1")
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "energy-nifi-bridge-v1", "enable.auto.commit": False, "auto.offset.reset": "earliest", "isolation.level": "read_committed"})
    consumer.subscribe([RESPONSE_TOPIC])
    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            persist_response(client, message, epoch)
            result = process_response(message, producer)
            consumer.commit(message=message, asynchronous=False)
            print(json.dumps(result), flush=True)
            if args.once:
                break
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
