"""Build an immutable canonical ATL snapshot from committed Bronze manifests.

A single host is required; the local lock does not coordinate other machines.
"""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import sys
import tempfile
from pathlib import Path

from minio import Minio
from minio.error import S3Error
from pyspark.sql import SparkSession, Window, functions as F

from energy.ingestion.bronze import put_immutable
from energy.processing.atl import normalize_atl
import energy.processing.atl as atl_module


def read_object(client, bucket, key):
    response = client.get_object(bucket, key)
    try:
        return response.read()
    finally:
        response.close()
        response.release_conn()


def build_snapshot(client, spark, workdir: Path, *, include_stream=False, quality_gx=False):
    """Recompute committed batch and optional real stream inputs into a snapshot."""
    objects = sorted(item.object_name for item in client.list_objects("bronze", prefix="atl/manifests/", recursive=True) if item.object_name.endswith(".json"))
    if not objects:
        raise ValueError("no committed Bronze manifests")
    manifests = [(key, read_object(client, "bronze", key)) for key in objects]
    stream_keys = sorted(item.object_name for item in client.list_objects("bronze", prefix="structured/commits/", recursive=True) if item.object_name.endswith(".json")) if include_stream else []
    stream_commits = [(key, read_object(client, "bronze", key)) for key in stream_keys]
    transform_source = Path(atl_module.__file__).read_bytes() + Path(__file__).read_bytes()
    if quality_gx:
        from energy.processing import gx_quality
        transform_source += Path(gx_quality.__file__).read_bytes()
    transform_hash = hashlib.sha256(transform_source).hexdigest()
    identity = [("batch/" + key, body) for key, body in manifests] + [("stream/" + key, body) for key, body in stream_commits]
    snapshot_id = hashlib.sha256(transform_hash.encode() + str(include_stream).encode() + b"\n" + b"\n".join(key.encode() + b":" + hashlib.sha256(body).hexdigest().encode() for key, body in identity)).hexdigest()
    for bucket in ("silver", "quarantine"):
        if not client.bucket_exists(bucket):
            client.make_bucket(bucket)
    commit_key = f"atl/snapshots/{snapshot_id}/manifest.json"
    try:
        existing = json.loads(read_object(client, "silver", commit_key))
        for item in existing["objects"]:
            content = read_object(client, item["bucket"], item["key"])
            if len(content) != item["size"] or hashlib.sha256(content).hexdigest() != item["sha256"]:
                raise ValueError("committed snapshot object checksum mismatch")
        return {**existing, "status": "existing"}
    except S3Error as exc:
        if exc.code not in {"NoSuchKey", "NoSuchObject"}:
            raise

    workdir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="atl-snapshot-", dir=workdir) as temp:
        root = Path(temp)
        input_path = root / "input.jsonl"
        input_count = 0
        with input_path.open("w", encoding="utf-8") as stream:
            for _, body in manifests:
                manifest = json.loads(body)
                raw = read_object(client, "bronze", "atl/" + manifest["raw_path"])
                if hashlib.sha256(raw).hexdigest() != manifest["sha256"]:
                    raise ValueError("Bronze checksum mismatch")
                payload = json.loads(raw)
                if not isinstance(payload.get("data"), list) or len(payload["data"]) != manifest["row_count"]:
                    raise ValueError("Bronze manifest row count mismatch")
                for row in payload["data"]:
                    canonical = json.dumps(row, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
                    record = dict(row) if isinstance(row, dict) else {"_malformed_row": True, "_raw_row": canonical.decode()}
                    record.update({"ingested_at_utc": manifest["ingested_at_utc"], "payload_hash": hashlib.sha256(canonical).hexdigest()})
                    stream.write(json.dumps(record, separators=(",", ":")) + "\n")
                    input_count += 1
            stream_count = 0
            for _, body in stream_commits:
                marker = json.loads(body)
                for item in marker["real_objects"]:
                    key = item["key"]
                    if not key.startswith("structured/staging/real/valid/") or ".." in key.split("/"):
                        raise ValueError("invalid stream staging path")
                    data = read_object(client, "silver", key)
                    if hashlib.sha256(data).hexdigest() != item["sha256"]:
                        raise ValueError("stream staging checksum mismatch")
                    record = json.loads(data)
                    if record.get("source") != "rest" or record.get("is_simulated") is not False or record.get("dataset_id") != "ATL":
                        raise ValueError("stream record is not a real ATL observation")
                    stream.write(json.dumps(record, separators=(",", ":")) + "\n")
                    input_count += 1
                    stream_count += 1
        if not input_count:
            raise ValueError("all committed Bronze responses are empty")
        frame = spark.read.json(str(input_path))
        required = {"startTime", "publishTime", "settlementDate", "settlementPeriod", "quantity"}
        for name in required - set(frame.columns):
            frame = frame.withColumn(name, F.lit(None))
        latest, invalid = normalize_atl(frame)
        latest = latest.cache()
        invalid = invalid.cache()
        valid_count, invalid_count = latest.count(), invalid.count()
        gap_frame = (latest.select("event_time_utc")
            .withColumn("previous", F.lag("event_time_utc").over(Window.orderBy("event_time_utc")))
            .withColumn("missing_steps", ((F.unix_timestamp("event_time_utc") - F.unix_timestamp("previous")) / 1800 - 1).cast("int"))
            .filter(F.col("missing_steps") > 0))
        gaps = [{"after_utc": row.previous_utc, "before_utc": row.next_utc, "missing_steps": row.missing_steps} for row in gap_frame.orderBy("event_time_utc").select(F.date_format("previous", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("previous_utc"), F.date_format("event_time_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("next_utc"), "missing_steps").collect()]
        canonical = latest.select("dataset_id", "event_time_utc", "publish_time_utc", "ingested_at_utc", "settlement_date", "settlement_period", "demand_mw", "source", "payload_hash", "schema_version", "is_simulated", "event_date_utc")
        quality_result = None
        if quality_gx:
            quality_result = gx_quality.validate_candidate(canonical)
            if not quality_result["success"]:
                raise ValueError("Great Expectations validation failed; Silver snapshot not published")
        canonical.write.mode("error").partitionBy("dataset_id", "event_date_utc").parquet(str(root / "valid"))
        invalid.write.mode("error").parquet(str(root / "invalid"))
        latest.unpersist()
        invalid.unpersist()
        uploaded = []
        for folder, bucket in (("valid", "silver"), ("invalid", "quarantine")):
            for file in sorted((root / folder).rglob("*.parquet")):
                key = f"atl/snapshots/{snapshot_id}/{file.relative_to(root / folder).as_posix()}"
                data = file.read_bytes()
                put_immutable(client, bucket, key, data)
                uploaded.append({"bucket": bucket, "key": key, "sha256": hashlib.sha256(data).hexdigest(), "size": len(data)})
        commit = {"snapshot_id": snapshot_id, "contract": "atl-v1", "transform_sha256": transform_hash, "input_manifests": objects, "input_stream_commits": stream_keys, "stream_rows": stream_count, "input_rows": input_count, "latest_rows": valid_count, "invalid_rows": invalid_count, "gaps": gaps, "objects": uploaded}
        if quality_result is not None:
            commit["great_expectations"] = quality_result
        encoded = (json.dumps(commit, sort_keys=True, indent=2) + "\n").encode()
        put_immutable(client, "silver", commit_key, encoded)
        return {**commit, "status": "stored"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workdir", type=Path, default=Path("data/spark-work"))
    parser.add_argument("--include-stream", action="store_true", help="include committed real stream records; never replay")
    parser.add_argument("--quality-gx", action="store_true", help="validate normalized candidate with Great Expectations before publishing")
    args = parser.parse_args()
    args.workdir.mkdir(parents=True, exist_ok=True)
    # A single project-wide lock is shared by invocations using different workdirs.
    lock_dir = Path(__file__).resolve().parents[3] / "data" / "locks"
    lock_dir.mkdir(parents=True, exist_ok=True)
    with (lock_dir / "silver.lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        os.environ["PYSPARK_PYTHON"] = sys.executable
        client = Minio(os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://"), access_key=os.getenv("MINIO_ROOT_USER", "energy_local"), secret_key=os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me"), secure=False)
        spark = (SparkSession.builder.master("local[2]").appName("atl-candidate")
            .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        try:
            print(json.dumps(build_snapshot(client, spark, args.workdir, include_stream=args.include_stream, quality_gx=args.quality_gx)))
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
