"""Copy existing raw Bronze objects into an immutable Delta pilot snapshot.

This bounded snapshot preserves raw bytes, including malformed and replay Kafka
messages. It is not a continuous ingestion or a transactional Kafka sink.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath

from delta.tables import DeltaTable
from minio import Minio
from pyspark.sql.types import BinaryType, BooleanType, StringType, StructField, StructType

from energy.processing.delta_silver import create_delta_spark
from energy.processing.delta_lock import delta_writer_lock
from energy.processing.snapshot import read_object


SCHEMA = StructType([
    StructField("source_kind", StringType(), False),
    StructField("object_key", StringType(), False),
    StructField("manifest_key", StringType(), True),
    StructField("manifest_bytes", BinaryType(), True),
    StructField("ingested_at_utc", StringType(), True),
    StructField("declared_source", StringType(), True),
    StructField("tombstone_marker_present", BooleanType(), True),
    StructField("raw_sha256", StringType(), False),
    StructField("raw_bytes", BinaryType(), False),
])


def collect_raw(client):
    """Capture batch manifests, raw Kafka, commit markers and their evidence.

    Stream raw objects can include replay, invalid or uncommitted messages.
    Their presence must not be interpreted as a successful batch commit.
    """
    manifest_keys = sorted(o.object_name for o in client.list_objects("bronze", prefix="atl/manifests/", recursive=True) if o.object_name.endswith(".json"))
    stream_keys = sorted(o.object_name for o in client.list_objects("bronze", prefix="structured/raw/", recursive=True) if o.object_name.endswith(".json"))
    nifi_keys = sorted(o.object_name for o in client.list_objects("bronze", prefix="nifi/responses/", recursive=True) if o.object_name.endswith(".bin"))
    commit_keys = sorted(o.object_name for o in client.list_objects("bronze", prefix="structured/commits/", recursive=True) if o.object_name.endswith(".json"))
    tombstone_keys = {o.object_name.removeprefix("structured/tombstones/") for o in client.list_objects("bronze", prefix="structured/tombstones/", recursive=True)}
    nifi_tombstones = {o.object_name.removeprefix("nifi/tombstones/") for o in client.list_objects("bronze", prefix="nifi/tombstones/", recursive=True)}
    records = []
    for key in manifest_keys:
        manifest_bytes = read_object(client, "bronze", key)
        manifest = json.loads(manifest_bytes)
        path = PurePosixPath(manifest["raw_path"])
        if path.is_absolute() or ".." in path.parts:
            raise ValueError("unsafe batch raw path")
        raw_key = "atl/" + str(path)
        raw = read_object(client, "bronze", raw_key)
        digest = hashlib.sha256(raw).hexdigest()
        if digest != manifest["sha256"]:
            raise ValueError("batch raw checksum mismatch")
        stamp = manifest.get("ingested_at_utc")
        records.append(("batch_manifest", raw_key, key, manifest_bytes, stamp if isinstance(stamp, str) else None, "rest", None, digest, raw))
    for key in stream_keys:
        raw = read_object(client, "bronze", key)
        stamp = declared_source = None
        try:
            decoded = json.loads(raw)
            if isinstance(decoded, dict):
                stamp = decoded.get("ingested_at_utc")
                declared_source = decoded.get("source")
        except (ValueError, UnicodeDecodeError):
            pass
        suffix = key.removeprefix("structured/raw/")
        records.append(("kafka_raw", key, None, None, stamp if isinstance(stamp, str) else None,
                        declared_source if isinstance(declared_source, str) else None,
                        True if suffix in tombstone_keys else None, hashlib.sha256(raw).hexdigest(), raw))
    for key in nifi_keys:
        raw = read_object(client, "bronze", key)
        suffix = key.removeprefix("nifi/responses/")
        records.append(("nifi_response", key, None, None, None, None,
                        True if suffix in nifi_tombstones else None, hashlib.sha256(raw).hexdigest(), raw))
    evidence = {}
    for key in commit_keys:
        raw = read_object(client, "bronze", key)
        marker = json.loads(raw)
        if not isinstance(marker, dict) or not isinstance(marker.get("real_objects"), list):
            raise ValueError("invalid stream commit marker")
        records.append(("stream_commit", key, None, None, None, None, None, hashlib.sha256(raw).hexdigest(), raw))
        for item in marker["real_objects"]:
            object_key = item["key"]
            if not object_key.startswith("structured/staging/real/valid/") or ".." in object_key.split("/"):
                raise ValueError("invalid committed stream evidence path")
            if object_key in evidence and evidence[object_key] != item["sha256"]:
                raise ValueError("conflicting committed stream evidence")
            evidence[object_key] = item["sha256"]
    for key, expected in sorted(evidence.items()):
        raw = read_object(client, "silver", key)
        digest = hashlib.sha256(raw).hexdigest()
        if digest != expected:
            raise ValueError("committed stream evidence checksum mismatch")
        records.append(("stream_valid_evidence", key, None, None, None, None, None, digest, raw))
    if not records:
        raise ValueError("no Bronze source objects found")
    return records


def snapshot_id(records):
    """Hash ordered record identity, metadata and payload digests."""
    descriptions = []
    for kind, key, manifest_key, manifest_bytes, stamp, source, tombstone, digest, _ in records:
        descriptions.append([kind, key, manifest_key, hashlib.sha256(manifest_bytes).hexdigest() if manifest_bytes is not None else None,
                             stamp, source, tombstone, digest])
    return hashlib.sha256(json.dumps({"schema": "bronze-raw-v1", "records": descriptions}, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()


def publish_delta_bronze(client, spark, bucket="delta-lake"):
    if not client.bucket_exists(bucket):
        raise ValueError("Delta bucket does not exist")
    records = collect_raw(client)
    identity = snapshot_id(records)
    prefix = f"bronze/raw/{identity}/"
    destination = f"s3a://{bucket}/{prefix}table"
    frame = spark.createDataFrame(records, SCHEMA).cache()
    if DeltaTable.isDeltaTable(spark, destination):
        status = "existing_verified"
    else:
        if any(client.list_objects(bucket, prefix=prefix, recursive=True)):
            raise ValueError("incomplete Bronze destination; inspect before retry")
        frame.write.format("delta").mode("errorifexists").save(destination)
        status = "stored_and_verified"
    restored = spark.read.format("delta").load(destination)
    columns = frame.columns
    if (restored.count() != len(records)
            or frame.select(columns).exceptAll(restored.select(columns)).limit(1).count()
            or restored.select(columns).exceptAll(frame.select(columns)).limit(1).count()):
        raise ValueError("Delta Bronze does not match the captured raw objects")
    return {"status": status, "snapshot_id": identity, "records": len(records),
            "batch_manifests": sum(row[0] == "batch_manifest" for row in records),
            "kafka_raw_objects": sum(row[0] == "kafka_raw" for row in records),
            "nifi_response_objects": sum(row[0] == "nifi_response" for row in records),
            "stream_commits": sum(row[0] == "stream_commit" for row in records),
            "stream_evidence": sum(row[0] == "stream_valid_evidence" for row in records), "table": destination}


def main():
    argparse.ArgumentParser(description=__doc__).parse_args()
    endpoint = os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://")
    access = os.getenv("MINIO_ROOT_USER", "energy_local")
    secret = os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me")
    client = Minio(endpoint, access_key=access, secret_key=secret, secure=False)
    with delta_writer_lock():
        spark = create_delta_spark(endpoint, access, secret, "energy-delta-bronze-pilot")
        try:
            print(json.dumps(publish_delta_bronze(client, spark)))
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
