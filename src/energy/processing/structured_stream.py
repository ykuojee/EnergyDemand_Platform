"""Kafka -> immutable Bronze -> validated, isolated streaming staging.

The checkpoint and single-writer lock are local persistent files. Output keys
are Kafka coordinates, making a retried microbatch safe for this topic epoch.
This job does not publish canonical Silver or make exactly-once claims.
"""
from __future__ import annotations

import argparse
import base64
import fcntl
import hashlib
import json
import os
from pathlib import Path

from confluent_kafka import Producer
from minio import Minio
from pyspark.sql import SparkSession, functions as F

from energy.ingestion.bronze import put_immutable
from energy.ingestion.backfill import atomic_write
from energy.ingestion.stream import DLQ_TOPIC, RAW_TOPIC, ensure_topics, send
from energy.processing.atl import validate_atl


def decode_envelope(value):
    """Validate routing metadata and payload identity without trusting input."""
    envelope = json.loads(value)
    if not isinstance(envelope, dict) or envelope.get("dataset_id") != "ATL" or envelope.get("schema_version") != "1":
        raise ValueError("invalid dataset or version")
    mode, simulated, payload = envelope.get("source"), envelope.get("is_simulated"), envelope.get("payload")
    if mode not in ("polling", "replay") or type(simulated) is not bool or simulated != (mode == "replay") or not isinstance(payload, dict):
        raise ValueError("invalid source or payload")
    if not isinstance(envelope.get("ingested_at_utc"), str) or not isinstance(payload.get("startTime"), str) or envelope.get("event_time_utc") != payload["startTime"]:
        raise ValueError("invalid event metadata")
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()
    if digest != envelope.get("payload_hash"):
        raise ValueError("payload hash mismatch")
    return envelope


def key_for(epoch, topic, partition, offset):
    if not epoch or any(c not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-" for c in epoch):
        raise ValueError("invalid stream epoch")
    return f"{epoch}/{topic}/{partition}/{offset}.json"


def process_batch(batch, batch_id, *, client, producer, epoch, hot_root=None):
    """Persist source bytes before Spark validation; Spark retries on failure."""
    messages = batch.select("topic", "partition", "offset", "value").collect()
    records = []
    committed_real = []
    hot_records = {"real": [], "replay": []}
    for msg in messages:
        coord = key_for(epoch, msg.topic, msg.partition, msg.offset)
        raw = bytes(msg.value) if msg.value is not None else b""
        # Preserve even malformed/tombstone messages before transformations.
        put_immutable(client, "bronze", f"structured/raw/{coord}", raw)
        if msg.value is None:
            put_immutable(client, "bronze", f"structured/tombstones/{coord}", b'{"is_tombstone":true}')
        try:
            envelope = decode_envelope(raw)
        except (ValueError, TypeError, UnicodeDecodeError):
            failure = {"reason": "invalid_envelope", "raw_base64": base64.b64encode(raw).decode(), "topic": msg.topic, "partition": msg.partition, "offset": msg.offset}
            put_immutable(client, "quarantine", f"structured/envelopes/{coord}", json.dumps(failure, sort_keys=True).encode())
            send(producer, DLQ_TOPIC, f"{msg.topic}|{msg.partition}|{msg.offset}", failure)
            continue
        payload = dict(envelope["payload"])
        payload.update({"ingested_at_utc": envelope["ingested_at_utc"], "payload_hash": envelope["payload_hash"], "_mode": envelope["source"], "_simulated": envelope["is_simulated"], "_topic": msg.topic, "_partition": msg.partition, "_offset": msg.offset})
        records.append(json.dumps(payload, separators=(",", ":")))
    if records:
        spark = batch.sparkSession
        frame = spark.read.json(spark.sparkContext.parallelize(records, min(len(records), 2)))
        for name in {"startTime", "publishTime", "settlementDate", "settlementPeriod", "quantity"} - set(frame.columns):
            frame = frame.withColumn(name, F.lit(None))
        valid, invalid = validate_atl(frame)
        for rows, category, bucket in ((valid, "valid", "silver"), (invalid, "invalid", "quarantine")):
            # JSON is rendered by Spark in session UTC; each item has a stable key.
            for text in rows.toJSON().collect():
                item = json.loads(text)
                coord = key_for(epoch, item["_topic"], item["_partition"], item["_offset"])
                mode = "replay" if item["_simulated"] else "real"
                item["dataset_id"] = "ATL"
                item["source"] = "replay" if item["_simulated"] else "rest"
                item["is_simulated"] = item["_simulated"]
                item["schema_version"] = "1"
                if category == "valid":
                    item["demand_mw"] = item["quantity"]
                encoded = json.dumps(item, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
                object_key = f"structured/staging/{mode}/{category}/{coord}"
                put_immutable(client, bucket, object_key, encoded)
                if category == "valid" and mode == "real":
                    committed_real.append({"key": object_key, "sha256": hashlib.sha256(encoded).hexdigest()})
                if category == "valid":
                    hot_records[mode].append((coord, encoded))
                if category == "invalid":
                    send(producer, DLQ_TOPIC, f"{item['_topic']}|{item['_partition']}|{item['_offset']}", {"reason": item["quality_reason"], "topic": item["_topic"], "partition": item["_partition"], "offset": item["_offset"]})
    # A marker is visible to the batch reconciler only after every output and DLQ
    # send succeeded. A replay after a crash produces the identical marker.
    hot_inputs = []
    for mode, items in hot_records.items():
        if not items:
            continue
        content = b"\n".join(value for _, value in sorted(items)) + b"\n"
        key = f"structured/watermark-input/{mode}/{epoch}/{batch_id:020d}.jsonl"
        put_immutable(client, "bronze", key, content)
        hot_inputs.append({"mode": mode, "key": key, "sha256": hashlib.sha256(content).hexdigest()})
    marker = {"epoch": epoch, "batch_id": batch_id, "input_rows": len(messages), "real_objects": sorted(committed_real, key=lambda item: item["key"]), "watermark_inputs": hot_inputs}
    marker_data = json.dumps(marker, sort_keys=True, separators=(",", ":")).encode()
    put_immutable(client, "bronze", f"structured/commits/{epoch}/{batch_id:020d}.json", marker_data)
    # Publish file-source input only after the durable batch marker. The Spark
    # checkpoint advances after this callback returns, so a crash retries it.
    if hot_root is not None:
        for mode, items in hot_records.items():
            if not items:
                continue
            path = Path(hot_root) / mode / f"{epoch}-{batch_id:020d}.jsonl"
            content = b"\n".join(value for _, value in sorted(items)) + b"\n"
            if path.exists() and path.read_bytes() != content:
                raise ValueError(f"watermark input conflict: {path}")
            if not path.exists():
                atomic_write(path, content)
    print(json.dumps({"batch_id": batch_id, "input_rows": len(messages), "decoded_rows": len(records), "committed_real": len(committed_real)}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--checkpoint", default="data/checkpoints/structured-v1")
    parser.add_argument("--epoch", default=os.getenv("STREAM_EPOCH", "local-v1"))
    parser.add_argument("--trigger-seconds", type=int, default=30)
    parser.add_argument("--max-offsets", type=int, default=500)
    parser.add_argument("--hot-root", default="data/structured-watermark-input")
    parser.add_argument("--available-now", action="store_true")
    args = parser.parse_args()
    key_for(args.epoch, "test", 0, 0)
    if args.trigger_seconds < 1 or args.max_offsets < 1:
        parser.error("trigger and maximum offsets must be positive")
    checkpoint = Path(args.checkpoint).resolve()
    checkpoint.parent.mkdir(parents=True, exist_ok=True)
    lock_path = Path(__file__).resolve().parents[3] / "data" / "locks" / "structured.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092")
    with lock_path.open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        ensure_topics(bootstrap)
        client = Minio(os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://"), access_key=os.getenv("MINIO_ROOT_USER", "energy_local"), secret_key=os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me"), secure=False)
        for bucket in ("bronze", "silver", "quarantine"):
            if not client.bucket_exists(bucket):
                client.make_bucket(bucket)
        producer = Producer({"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True})
        spark = (SparkSession.builder.master("local[2]").appName("energy-structured-stream")
                 .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2").getOrCreate())
        try:
            source = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", bootstrap)
                      .option("subscribe", RAW_TOPIC).option("startingOffsets", "earliest")
                      .option("maxOffsetsPerTrigger", args.max_offsets).option("failOnDataLoss", "true").load())
            writer = (source.writeStream.option("checkpointLocation", str(checkpoint))
                      .foreachBatch(lambda frame, batch_id: process_batch(frame, batch_id, client=client, producer=producer, epoch=args.epoch, hot_root=args.hot_root)))
            writer = writer.trigger(availableNow=True) if args.available_now else writer.trigger(processingTime=f"{args.trigger_seconds} seconds")
            query = writer.start()
            query.awaitTermination()
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
