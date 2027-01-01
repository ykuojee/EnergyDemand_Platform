"""Restore committed watermark input files from immutable MinIO Bronze."""
import argparse
import hashlib
import json
import os
from pathlib import Path

from minio import Minio

from energy.ingestion.backfill import atomic_write
from energy.processing.snapshot import read_object
from energy.processing.structured_stream import key_for


def restore(client, root: Path):
    restored = existing = legacy = 0
    objects = sorted(item.object_name for item in client.list_objects("bronze", prefix="structured/commits/", recursive=True) if item.object_name.endswith(".json"))
    for object_key in objects:
        marker = json.loads(read_object(client, "bronze", object_key))
        epoch, batch_id = marker["epoch"], marker["batch_id"]
        key_for(epoch, "check", 0, 0)
        if type(batch_id) is not int or batch_id < 0:
            raise ValueError("invalid batch id")
        if "watermark_inputs" not in marker:
            legacy += 1
            continue
        for item in marker["watermark_inputs"]:
            mode = item["mode"]
            expected = f"structured/watermark-input/{mode}/{epoch}/{batch_id:020d}.jsonl"
            if mode not in ("real", "replay") or item["key"] != expected:
                raise ValueError("invalid watermark input path")
            content = read_object(client, "bronze", expected)
            if hashlib.sha256(content).hexdigest() != item["sha256"]:
                raise ValueError("watermark input checksum mismatch")
            path = root / mode / f"{epoch}-{batch_id:020d}.jsonl"
            if path.exists():
                if path.read_bytes() != content:
                    raise ValueError("watermark input conflict")
                existing += 1
            else:
                atomic_write(path, content)
                restored += 1
    return {"restored": restored, "existing": existing, "legacy_markers": legacy}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("data/structured-watermark-input"))
    args = parser.parse_args()
    client = Minio(os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://"), access_key=os.getenv("MINIO_ROOT_USER", "energy_local"), secret_key=os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me"), secure=False)
    print(json.dumps(restore(client, args.root)))


if __name__ == "__main__":
    main()
