"""Refresh a configurable overlapping REST date window on the single writer."""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from energy.ingestion.backfill import backfill


def refresh_window(now: datetime, overlap_hours: int):
    if now.tzinfo is None or overlap_hours < 1 or overlap_hours > 120:
        raise ValueError("now must be timezone-aware and overlap must be 1–120 hours")
    utc = now.astimezone(timezone.utc)
    return (utc - timedelta(hours=overlap_hours)).date(), utc.date() + timedelta(days=1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--overlap-hours", type=int, default=48)
    parser.add_argument("--output", type=Path, default=Path("data/staging"))
    args = parser.parse_args()
    start, end = refresh_window(datetime.now(timezone.utc), args.overlap_hours)
    for result in backfill(start, end, args.output, refresh=True):
        print(json.dumps(result))


if __name__ == "__main__":
    main()
