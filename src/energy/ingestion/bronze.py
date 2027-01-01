"""Copy validated local staging responses and manifests into MinIO Bronze."""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
from pathlib import Path

from minio import Minio
from minio.error import S3Error


def put_immutable(client, bucket: str, key: str, data: bytes):
    """Single writer: existing content must match; never replace a conflicting object."""
    try:
        response = client.get_object(bucket, key)
        try:
            existing = response.read()
        finally:
            response.close()
            response.release_conn()
    except S3Error as exc:
        if exc.code not in {"NoSuchKey", "NoSuchObject"}:
            raise
        client.put_object(bucket, key, io.BytesIO(data), len(data), content_type="application/json")
        return "stored"
    if existing != data:
        raise ValueError(f"immutable object conflict: {key}")
    return "existing"


def put_manifest(client, bucket: str, key: str, data: bytes):
    """Keep the first commit time, accepting later identical source responses.

    Each observation of the response is also stored as an immutable receipt.
    This prevents separate staging directories from conflicting merely because
    they ingested the same response at different times.
    """
    try:
        response = client.get_object(bucket, key)
        try:
            previous = response.read()
        finally:
            response.close()
            response.release_conn()
    except S3Error as exc:
        if exc.code not in {"NoSuchKey", "NoSuchObject"}:
            raise
        return put_immutable(client, bucket, key, data)
    before, after = json.loads(previous), json.loads(data)
    if not isinstance(before, dict) or not isinstance(after, dict):
        raise ValueError(f"invalid manifest: {key}")
    before.pop("ingested_at_utc", None)
    after.pop("ingested_at_utc", None)
    if before != after:
        raise ValueError(f"immutable manifest conflict: {key}")
    return "existing"


def publish(client, root: Path, bucket="bronze"):
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)
    results = []
    for path in sorted((root / "manifests").rglob("*.json")):
        manifest_bytes = path.read_bytes()
        manifest = json.loads(manifest_bytes)
        raw_rel = Path(manifest["raw_path"])
        if raw_rel.is_absolute() or ".." in raw_rel.parts:
            raise ValueError("invalid raw path in manifest")
        raw = (root / raw_rel).read_bytes()
        if hashlib.sha256(raw).hexdigest() != manifest["sha256"]:
            raise ValueError(f"checksum mismatch: {path}")
        # The manifest is the commit marker and is written only after the payload.
        raw_key = "atl/" + manifest["raw_path"]
        put_immutable(client, bucket, raw_key, raw)
        key = "atl/" + path.relative_to(root).as_posix()
        status = put_manifest(client, bucket, key, manifest_bytes)
        receipt_hash = hashlib.sha256(manifest_bytes).hexdigest()
        receipt_key = "atl/receipts/" + path.parent.name + "/" + receipt_hash + ".json"
        put_immutable(client, bucket, receipt_key, manifest_bytes)
        results.append({"manifest": key, "status": status})
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--staging", type=Path, default=Path("data/staging"))
    args = parser.parse_args()
    client = Minio(os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://"), access_key=os.getenv("MINIO_ROOT_USER", "energy_local"), secret_key=os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me"), secure=False)
    for result in publish(client, args.staging):
        print(json.dumps(result))


if __name__ == "__main__":
    main()
