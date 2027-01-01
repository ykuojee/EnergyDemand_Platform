"""Compare documented PostgreSQL columns with the live read-only warehouse schema."""
import json
import os

import psycopg

from energy.catalog import load_catalog


def main():
    assets = [asset for asset in load_catalog()["assets"] if asset["technology"].startswith("PostgreSQL")]
    checked = []
    with psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("POSTGRES_PORT", "15432")),
                         dbname=os.getenv("POSTGRES_DB", "energy"), user=os.getenv("ENERGY_READER_USER", "energy_reader"),
                         password=os.getenv("ENERGY_READER_PASSWORD", "energy_reader_local")) as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        for asset in assets:
            parts = asset["location"].split(".")
            if len(parts) != 2 or parts[0] != "public":
                raise ValueError(f"invalid PostgreSQL catalog location: {asset['id']}")
            columns = dict(conn.execute("SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = %s AND table_name = %s", parts).fetchall())
            if not columns:
                raise ValueError(f"missing or inaccessible relation: {asset['id']}")
            for field in asset["fields"]:
                if columns.get(field["name"]) != field["type"]:
                    raise ValueError(f"column mismatch: {asset['id']}.{field['name']}")
            checked.append({"asset": asset["id"], "documented_fields": len(asset["fields"]), "actual_columns": len(columns)})
    print(json.dumps({"status": "verified", "postgres_assets": checked}))


if __name__ == "__main__":
    main()
