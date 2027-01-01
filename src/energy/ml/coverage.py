"""Measure half-hourly warehouse coverage without filling missing observations."""

import argparse
from collections import defaultdict
from datetime import datetime, timedelta, timezone
import json
import os

STEP = timedelta(minutes=30)


def utc_slot(value):
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamps must include a timezone")
    value = value.astimezone(timezone.utc)
    if value.minute not in (0, 30) or value.second or value.microsecond:
        raise ValueError("timestamps must lie on the UTC half-hour grid")
    return value


def coverage(start, end, observations):
    """Report monthly counts and missing intervals for [start, end)."""
    start, end = utc_slot(start), utc_slot(end)
    if start >= end:
        raise ValueError("start must precede end")
    observed = set()
    for value in observations:
        value = utc_slot(value)
        if not start <= value < end:
            raise ValueError("observation outside requested interval")
        if value in observed:
            raise ValueError("duplicate observation")
        observed.add(value)
    months = defaultdict(lambda: {"expected": 0, "observed": 0})
    gaps = []
    gap_start = None
    current = start
    while current < end:
        month = months[current.strftime("%Y-%m")]
        month["expected"] += 1
        if current in observed:
            month["observed"] += 1
            if gap_start is not None:
                gaps.append({"start_utc": gap_start.isoformat(), "end_utc": current.isoformat(),
                             "missing_slots": (current - gap_start) // STEP})
                gap_start = None
        elif gap_start is None:
            gap_start = current
        current += STEP
    if gap_start is not None:
        gaps.append({"start_utc": gap_start.isoformat(), "end_utc": end.isoformat(),
                     "missing_slots": (end - gap_start) // STEP})
    expected = (end - start) // STEP
    monthly = [{"month": month, **counts, "missing": counts["expected"] - counts["observed"],
                "coverage_percent": 100 * counts["observed"] / counts["expected"]}
               for month, counts in sorted(months.items())]
    return {"start_utc": start.isoformat(), "end_utc": end.isoformat(), "expected": expected,
            "observed": len(observed), "missing": expected - len(observed),
            "coverage_percent": 100 * len(observed) / expected, "months": monthly, "gaps": gaps}


def parse_timestamp(value):
    return utc_slot(datetime.fromisoformat(value.replace("Z", "+00:00")))


def main():
    import psycopg

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=parse_timestamp, required=True)
    parser.add_argument("--end", type=parse_timestamp, required=True)
    args = parser.parse_args()
    with psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("POSTGRES_PORT", "15432")),
                         dbname=os.getenv("POSTGRES_DB", "energy"), user=os.getenv("ENERGY_READER_USER", "energy_reader"),
                         password=os.getenv("ENERGY_READER_PASSWORD", "energy_reader_local")) as conn:
        rows = conn.execute("SELECT event_time_utc FROM fact_demand WHERE dataset_id = %s AND event_time_utc >= %s AND event_time_utc < %s ORDER BY event_time_utc",
                            ("ATL", args.start, args.end)).fetchall()
    print(json.dumps(coverage(args.start, args.end, (row[0] for row in rows)), indent=2))


if __name__ == "__main__":
    main()
