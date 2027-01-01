"""Build a GX-gated Silver Delta snapshot directly from Bronze Delta evidence."""
import argparse
import hashlib
import json
import os
import re
from pathlib import Path, PurePosixPath

from minio import Minio
from pyspark.sql import functions as F

import energy.processing.atl as atl
import energy.processing.delta_bronze as bronze
import energy.processing.gx_quality as quality
from energy.ingestion.bronze import put_immutable
from energy.processing.delta_gold import require_equal
from energy.processing.delta_lock import delta_writer_lock
from energy.processing.delta_publication import write_or_verify_table
from energy.processing.delta_silver import create_delta_spark
from energy.processing.gold import validate_silver
from energy.processing.structured_stream import decode_envelope

SILVER_COLUMNS = ["dataset_id", "event_time_utc", "publish_time_utc", "ingested_at_utc", "settlement_date", "settlement_period", "demand_mw", "source", "payload_hash", "schema_version", "is_simulated", "event_date_utc"]
KINDS = ("batch_manifest", "kafka_raw", "nifi_response", "stream_commit", "stream_valid_evidence")


def decode_bronze_rows(rows, expected_id):
    """Validate Bronze identity and use only marker-confirmed real envelopes."""
    if not re.fullmatch(r"[0-9a-f]{64}", expected_id):
        raise ValueError("invalid Bronze snapshot id")
    order = {name: i for i, name in enumerate(KINDS)}
    rows = [tuple(row) for row in rows]
    if any(row[0] not in order for row in rows):
        raise ValueError("unexpected Bronze record kind")
    rows.sort(key=lambda row: (order[row[0]], row[2] if row[0] == "batch_manifest" else row[1]))
    for row in rows:
        if hashlib.sha256(bytes(row[8])).hexdigest() != row[7]:
            raise ValueError("Bronze raw bytes checksum mismatch")
    if bronze.snapshot_id(rows) != expected_id:
        raise ValueError("Bronze snapshot identity mismatch")
    batch, raw, commits, evidence = [], {}, [], {}
    for kind, key, manifest_key, manifest_bytes, stamp, source, tombstone, digest, content in rows:
        content = bytes(content)
        if kind == "batch_manifest":
            manifest = json.loads(bytes(manifest_bytes))
            raw_path = PurePosixPath(manifest["raw_path"])
            if raw_path.is_absolute() or ".." in raw_path.parts or key != "atl/" + str(raw_path):
                raise ValueError("invalid batch path")
            payload = json.loads(content)
            if (manifest.get("sha256") != digest or not isinstance(payload, dict)
                    or not isinstance(payload.get("data"), list) or manifest.get("row_count") != len(payload["data"])
                    or stamp != manifest.get("ingested_at_utc")):
                raise ValueError("invalid batch manifest or data")
            for item in payload["data"]:
                canonical = json.dumps(item, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
                record = dict(item) if isinstance(item, dict) else {"_malformed_row": True, "_raw_row": canonical.decode()}
                record.update({"ingested_at_utc": stamp, "payload_hash": hashlib.sha256(canonical).hexdigest(), "_bronze_source_ref": manifest_key})
                batch.append(record)
        elif kind == "kafka_raw":
            if key in raw:
                raise ValueError("duplicate raw Kafka coordinates")
            raw[key] = content
        elif kind == "stream_commit":
            commits.append((key, json.loads(content)))
        elif kind == "stream_valid_evidence":
            if key in evidence:
                raise ValueError("duplicate stream evidence")
            evidence[key] = (digest, content)
    if not commits:
        raise ValueError("Bronze snapshot lacks stream commit markers")
    selected, seen = [], set()
    for marker_key, marker in commits:
        if not isinstance(marker, dict) or not isinstance(marker.get("real_objects"), list):
            raise ValueError("invalid stream marker")
        for ref in marker["real_objects"]:
            key, expected_hash = ref["key"], ref["sha256"]
            prefix = "structured/staging/real/valid/"
            if not key.startswith(prefix) or ".." in key.split("/") or key in seen:
                raise ValueError("invalid or duplicate stream evidence reference")
            seen.add(key)
            raw_key = "structured/raw/" + key.removeprefix(prefix)
            if raw_key not in raw or key not in evidence or evidence[key][0] != expected_hash:
                raise ValueError("committed stream input or evidence missing or corrupted")
            envelope = decode_envelope(raw[raw_key])
            staged = json.loads(evidence[key][1])
            if (envelope["source"] != "polling" or envelope["is_simulated"] is not False
                    or staged.get("source") != "rest" or staged.get("is_simulated") is not False
                    or staged.get("dataset_id") != "ATL" or staged.get("payload_hash") != envelope["payload_hash"]):
                raise ValueError("committed stream evidence disagrees with raw envelope")
            for field in ("startTime", "publishTime", "settlementDate", "settlementPeriod", "quantity"):
                if staged.get(field) != envelope["payload"].get(field):
                    raise ValueError("committed stream content disagrees with raw envelope")
            record = dict(envelope["payload"])
            # Match the timestamp stored by the committed Spark staging record.
            # Its JSON serialization has millisecond precision; the original
            # full-precision receipt remains preserved in the raw envelope.
            record.update({"ingested_at_utc": staged.get("ingested_at_utc"), "payload_hash": envelope["payload_hash"], "_bronze_source_ref": raw_key})
            selected.append(record)
    if not batch and not selected:
        raise ValueError("no eligible observations")
    return batch + selected, {"batch_rows": len(batch), "stream_rows": len(selected), "commit_markers": len(commits)}


def publish_silver(client, spark, bronze_id, bucket="delta-lake"):
    if not re.fullmatch(r"[0-9a-f]{64}", bronze_id):
        raise ValueError("invalid Bronze snapshot id")
    if not client.bucket_exists(bucket):
        raise ValueError("Delta bucket does not exist")
    source = spark.read.format("delta").load(f"s3a://{bucket}/bronze/raw/{bronze_id}/table")
    entries, counts = decode_bronze_rows(source.select(*bronze.SCHEMA.fieldNames()).collect(), bronze_id)
    data = spark.read.json(spark.sparkContext.parallelize([json.dumps(x, separators=(",", ":")) for x in entries], 2))
    for name in {"startTime", "publishTime", "settlementDate", "settlementPeriod", "quantity"} - set(data.columns):
        data = data.withColumn(name, F.lit(None))
    latest, invalid = atl.normalize_atl(data)
    canonical = latest.select(*SILVER_COLUMNS).cache()
    quarantine = invalid.select("_bronze_source_ref", "quality_reason", F.to_json(F.struct(*invalid.columns)).alias("record_json")).cache()
    validate_silver(canonical)
    report = quality.validate_candidate(canonical)
    if not report["success"]:
        raise ValueError("Great Expectations validation failed; Silver not published")
    transform = hashlib.sha256(Path(__file__).read_bytes() + Path(atl.__file__).read_bytes() + Path(quality.__file__).read_bytes() + Path(bronze.__file__).read_bytes()).hexdigest()
    run_id = hashlib.sha256((bronze_id + transform).encode()).hexdigest()
    prefix = f"silver/from-bronze/{run_id}/"
    reused = []
    for name, frame in (("table", canonical), ("quarantine", quarantine)):
        reused.append(write_or_verify_table(client, spark, bucket, prefix + name, frame, f"Silver {name}"))
    result = {"status": "stored_and_verified", "run_id": run_id, "bronze_snapshot_id": bronze_id,
              "transform_sha256": transform, **counts, "silver_rows": canonical.count(),
              "quarantine_rows": quarantine.count(), "great_expectations": report, "prefix": f"s3a://{bucket}/{prefix}"}
    put_immutable(client, bucket, prefix + "manifest.json", (json.dumps(result, sort_keys=True, indent=2) + "\n").encode())
    return {**result, "status": "existing_verified" if all(reused) else "stored_and_verified"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bronze", required=True)
    args = parser.parse_args()
    endpoint = os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://")
    access = os.getenv("MINIO_ROOT_USER", "energy_local")
    secret = os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me")
    client = Minio(endpoint, access_key=access, secret_key=secret, secure=False)
    with delta_writer_lock():
        spark = create_delta_spark(endpoint, access, secret, "energy-bronze-to-silver")
        try:
            print(json.dumps(publish_silver(client, spark, args.bronze)))
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
