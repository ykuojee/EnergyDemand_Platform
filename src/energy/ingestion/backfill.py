"""Incremental ATL REST acquisition into a local, content-addressed staging area.

This initial staging implementation is not the eventual MinIO Bronze layer.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import tempfile
import time
import uuid
from datetime import date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

BASE_URL = "https://data.elexon.co.uk/bmrs/api/v1"


def windows(start: date, end: date):
    """Yield date boundaries, at most seven days apart; endpoint ends may overlap."""
    if start >= end:
        raise ValueError("start must be earlier than end")
    while start < end:
        stop = min(start + timedelta(days=7), end)
        yield start, stop
        start = stop


def retry_delay(value: str | None, attempt: int, now=None) -> float:
    if value:
        try:
            return max(0.0, float(value))
        except ValueError:
            try:
                target = parsedate_to_datetime(value)
                return max(0.0, (target - (now or datetime.now(timezone.utc))).total_seconds())
            except (ValueError, TypeError, OverflowError):
                pass
    return min(60.0, 2**attempt + random.uniform(0, 1))


def fetch(start: date, end: date, *, base_url=None, attempts=5, timeout=30, opener=urlopen, sleep=time.sleep) -> bytes:
    if attempts < 1:
        raise ValueError("attempts must be positive")
    base_url = base_url or os.getenv("ELEXON_BASE_URL", BASE_URL)
    query = urlencode({"from": start.isoformat(), "to": end.isoformat(), "format": "json"})
    request = Request(f"{base_url.rstrip('/')}/demand/actual/total?{query}", headers={"Accept": "application/json", "User-Agent": "energy-demand-academic/0.1"})
    for attempt in range(attempts):
        try:
            with opener(request, timeout=timeout) as response:
                body = response.read()
            payload = json.loads(body)
            if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
                raise ValueError("unexpected Elexon response: data must be a list")
            metadata = payload.get("metadata", {})
            if not isinstance(metadata, dict):
                raise ValueError("unexpected Elexon metadata")
            datasets = metadata.get("datasets")
            if datasets is not None and (not isinstance(datasets, list) or "ATL" not in datasets):
                raise ValueError("unexpected Elexon dataset")
            return body
        except HTTPError as exc:
            if exc.code != 429 and not 500 <= exc.code <= 599:
                raise
            if attempt == attempts - 1:
                raise
            sleep(retry_delay(exc.headers.get("Retry-After"), attempt))
        except (URLError, TimeoutError):
            if attempt == attempts - 1:
                raise
            sleep(retry_delay(None, attempt))
    raise AssertionError("unreachable")


def atomic_write(path: Path, content: bytes):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=".tmp-")
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(name, path)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def backfill(start: date, end: date, root: Path, *, fetcher=fetch, refresh=False):
    """Persist raw response before checkpoint; single process/writer only.

    A completed window is skipped unless refresh is requested. Refresh keeps
    earlier payloads and records each changed response as a separate manifest.
    """
    results = []
    for first, last in windows(start, end):
        window = f"{first.isoformat()}_{last.isoformat()}"
        checkpoint = root / "checkpoints" / f"{window}.json"
        if checkpoint.exists() and not refresh:
            try:
                saved = json.loads(checkpoint.read_text())
                relative = Path(saved["raw_path"])
                if relative.is_absolute() or ".." in relative.parts:
                    raise ValueError("invalid checkpoint path")
                raw = root / relative
                if raw.is_file() and hashlib.sha256(raw.read_bytes()).hexdigest() == saved["sha256"]:
                    results.append({"window": window, "status": "skipped"})
                    continue
            except (OSError, ValueError, KeyError, TypeError):
                # A missing or damaged checkpoint is recoverable by refetching.
                pass
        started = time.monotonic()
        try:
            body = fetcher(first, last)
        except Exception as exc:
            failure = {"dataset_id": "ATL", "source": "rest", "from": first.isoformat(), "to": last.isoformat(), "status": "failed", "error_type": type(exc).__name__, "duration_seconds": round(time.monotonic() - started, 3), "recorded_at_utc": datetime.now(timezone.utc).isoformat()}
            atomic_write(root / "failures" / window / f"{uuid.uuid4().hex}.json", (json.dumps(failure, indent=2) + "\n").encode())
            raise
        payload = json.loads(body)
        if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
            raise ValueError("unexpected Elexon response: data must be a list")
        digest = hashlib.sha256(body).hexdigest()
        raw_rel = Path("raw") / window / f"{digest}.json"
        raw_path = root / raw_rel
        if not raw_path.exists() or hashlib.sha256(raw_path.read_bytes()).hexdigest() != digest:
            atomic_write(raw_path, body)
        manifest_path = root / "manifests" / window / f"{digest}.json"
        if not manifest_path.exists():
            manifest = {"dataset_id": "ATL", "source": "rest", "from": first.isoformat(), "to": last.isoformat(), "ingested_at_utc": datetime.now(timezone.utc).isoformat(), "sha256": digest, "row_count": len(payload["data"]), "raw_path": raw_rel.as_posix(), "status": "success"}
            atomic_write(manifest_path, (json.dumps(manifest, indent=2) + "\n").encode())
        atomic_write(checkpoint, (json.dumps({"sha256": digest, "raw_path": raw_rel.as_posix()}) + "\n").encode())
        results.append({"window": window, "status": "stored", "row_count": len(payload["data"]), "sha256": digest})
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    parser.add_argument("--output", type=Path, default=Path("data/staging"))
    parser.add_argument("--refresh", action="store_true")
    args = parser.parse_args()
    for result in backfill(args.start, args.end, args.output, refresh=args.refresh):
        print(json.dumps(result))


if __name__ == "__main__":
    main()
