"""Durable Kafka-to-MinIO raw sink; offsets commit only after storage or DLQ."""
import argparse
import base64
import json
import os

from confluent_kafka import Consumer, Producer
from minio import Minio

from energy.ingestion.bronze import put_immutable
from energy.ingestion.stream import DLQ_TOPIC, RAW_TOPIC, ensure_topics, send


def persist_message(client, producer, message):
    value = message.value()
    try:
        decoded = json.loads(value)
        if not isinstance(decoded, dict) or decoded.get("dataset_id") != "ATL" or decoded.get("source") not in {"polling", "replay"} or not isinstance(decoded.get("payload"), dict) or decoded.get("is_simulated") != (decoded.get("source") == "replay"):
            raise ValueError("invalid envelope")
    except (ValueError, TypeError, UnicodeDecodeError):
        send(producer, DLQ_TOPIC, f"{message.topic()}|{message.partition()}|{message.offset()}", {"reason": "invalid_envelope", "raw_base64": base64.b64encode(value or b"").decode(), "topic": message.topic(), "partition": message.partition(), "offset": message.offset()})
        return "dlq"
    mode = "replay" if decoded["is_simulated"] else "polling"
    key = f"stream/{mode}/{message.topic()}/{message.partition()}/{message.offset()}.json"
    put_immutable(client, "bronze", key, value)
    return "stored"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--max-messages", type=int, default=0, help="exit after N records; 0 runs continuously")
    parser.add_argument("--idle-seconds", type=int, default=0, help="exit after an idle period; 0 disables")
    args = parser.parse_args()
    if args.max_messages < 0 or args.idle_seconds < 0:
        parser.error("limits must be nonnegative")
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092")
    ensure_topics(bootstrap)
    client = Minio(os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://"), access_key=os.getenv("MINIO_ROOT_USER", "energy_local"), secret_key=os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me"), secure=False)
    if not client.bucket_exists("bronze"):
        client.make_bucket("bronze")
    producer = Producer({"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True})
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "energy-bronze-v1", "auto.offset.reset": "earliest", "enable.auto.commit": False})
    consumer.subscribe([RAW_TOPIC])
    import time
    processed, last = 0, time.monotonic()
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                if args.idle_seconds and time.monotonic() - last >= args.idle_seconds:
                    break
                continue
            if msg.error():
                raise RuntimeError(str(msg.error()))
            result = persist_message(client, producer, msg)
            consumer.commit(message=msg, asynchronous=False)
            processed += 1
            last = time.monotonic()
            print(json.dumps({"status": result, "partition": msg.partition(), "offset": msg.offset()}), flush=True)
            if args.max_messages and processed >= args.max_messages:
                break
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
