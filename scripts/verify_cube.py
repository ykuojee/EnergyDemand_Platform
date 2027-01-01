"""Compare every cube row with independent aggregation of the warehouse facts."""
from collections import defaultdict
from datetime import timezone
import json
import math
import os
from zoneinfo import ZoneInfo

import psycopg

LONDON = ZoneInfo("Europe/London")
DIMENSIONS = {
    "total": (), "year": (0,), "year_month": (0, 1), "year_month_day": (0, 1, 2),
    "year_month_day_hour": (0, 1, 2, 4), "year_month_hour": (0, 1, 4),
    "year_hour": (0, 4), "hour": (4,), "month": (1,), "month_hour": (1, 4),
    "weekday": (3,), "weekday_hour": (3, 4), "year_month_weekday_hour": (0, 1, 3, 4),
}


def main():
    with psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("POSTGRES_PORT", "15432")),
                         dbname=os.getenv("POSTGRES_DB", "energy"), user=os.getenv("ENERGY_READER_USER", "energy_reader"),
                         password=os.getenv("ENERGY_READER_PASSWORD", "energy_reader_local")) as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        facts = conn.execute("SELECT event_time_utc, demand_mw FROM fact_demand WHERE dataset_id = %s", ("ATL",)).fetchall()
        rows = conn.execute("SELECT cube_level, year, month, local_date, weekday, local_hour, observed_slots, sum_demand_mw, mean_mw, min_mw, max_mw, observed_energy_mwh FROM vw_demand_cube").fetchall()
    if not facts:
        raise ValueError("no warehouse observations to verify")
    groups = defaultdict(list)
    for timestamp, demand in facts:
        local = timestamp.astimezone(timezone.utc).astimezone(LONDON)
        dimensions = (local.year, local.month, local.date(), local.isoweekday(), local.hour)
        for level, indexes in DIMENSIONS.items():
            key = (level, *(value if i in indexes else None for i, value in enumerate(dimensions)))
            groups[key].append(demand)
    if len(rows) != len(groups):
        raise ValueError(f"cube group count differs: {len(rows)} vs {len(groups)}")
    for row in rows:
        key = tuple(row[:6])
        values = groups.pop(key, None)
        if not values:
            raise ValueError(f"missing or duplicate cube group: {key}")
        total = math.fsum(values)
        expected = (len(values), total, total / len(values), min(values), max(values), total * 0.5)
        if not all(math.isclose(actual, reference, rel_tol=1e-10, abs_tol=1e-7)
                   for actual, reference in zip(row[6:], expected)):
            raise ValueError(f"cube measure mismatch: {key}")
    if groups:
        raise ValueError("cube is missing expected groups")
    print(json.dumps({"status": "verified", "observations": len(facts), "groups": len(rows), "levels": len(DIMENSIONS)}))


if __name__ == "__main__":
    main()
