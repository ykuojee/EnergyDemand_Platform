"""Kafka polling and isolated replay producers, with explicit at-least-once delivery."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaException

from energy.ingestion.backfill import fetch

RAW_TOPIC = "energy.demand.raw.v1"
DLQ_TOPIC = "energy.demand.dlq.v1"


def event(row, mode, now=None):
    if mode not in {"polling", "replay"} or not isinstance(row, dict) or not isinstance(row.get("startTime"), str):
        raise ValueError("invalid stream mode or ATL row")
    stamp = (now or datetime.now(timezone.utc)).isoformat()
    digest = hashlib.sha256(json.dumps(row, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()
    return {"schema_version": "1", "dataset_id": "ATL", "event_time_utc": row["startTime"], "source": mode, "ingested_at_utc": stamp, "is_simulated": mode == "replay", "payload_hash": digest, "payload": row}


def send(producer, topic, key, payload, timeout=30):
    errors = []
    def delivered(error, _message):
        if error:
            errors.append(str(error))
    producer.produce(topic, key=key.encode(), value=json.dumps(payload, separators=(",", ":")).encode(), on_delivery=delivered)
    if producer.flush(timeout) or errors:
        raise RuntimeError("Kafka delivery failed or timed out")


def publish_rows(producer, rows, mode, delay=0):
    count = 0
    for row in rows:
        item = event(row, mode)
        send(producer, RAW_TOPIC, f"ATL|{item['event_time_utc']}", item)
        count += 1
        if delay:
            time.sleep(delay)
    return count


def ensure_topics(bootstrap):
    admin = AdminClient({"bootstrap.servers": bootstrap})
    futures = admin.create_topics([NewTopic(RAW_TOPIC, 1, 1), NewTopic(DLQ_TOPIC, 1, 1)], request_timeout=30)
    for future in futures.values():
        try:
            future.result()
        except KafkaException as exc:
            from confluent_kafka import KafkaError
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["polling", "replay"], required=True)
    parser.add_argument("--file", type=Path, help="Elexon JSON response for replay")
    parser.add_argument("--delay", type=float, default=0.0, help="seconds between replay records")
    parser.add_argument("--interval", type=int, default=90)
    parser.add_argument("--once", action="store_true", help="poll once and exit")
    args = parser.parse_args()
    if args.delay < 0 or args.interval < 60:
        parser.error("delay must be nonnegative and polling interval at least 60 seconds")
    if args.mode == "replay" and not args.file:
        parser.error("--file is required for replay")
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092")
    ensure_topics(bootstrap)
    producer = Producer({"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True, "delivery.timeout.ms": 30000})
    if args.mode == "replay":
        data = json.loads(args.file.read_bytes())["data"]
        print(json.dumps({"mode": "replay", "published": publish_rows(producer, data, "replay", args.delay)}))
        return
    while True:
        today = datetime.now(timezone.utc).date()
        data = json.loads(fetch(today - timedelta(days=2), today + timedelta(days=1)))["data"]
        print(json.dumps({"mode": "polling", "published": publish_rows(producer, data, "polling")}), flush=True)
        if args.once:
            break
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
