"""Apply versioned warehouse SQL once, in order, under a PostgreSQL lock."""
import json
import os
from pathlib import Path

import psycopg

MIGRATIONS = Path(__file__).resolve().parents[3] / "infra" / "sql"
LOCK_ID = 7736202601


def apply_migrations(conn, directory=MIGRATIONS):
    if not conn.autocommit:
        raise ValueError("migration connection must use autocommit")
    applied = []
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_lock(%s)", (LOCK_ID,))
        try:
            for path in sorted(directory.glob("[0-9][0-9][0-9]_*.sql")):
                cur.execute("SELECT to_regclass('schema_migrations')")
                if cur.fetchone()[0] is not None:
                    cur.execute("SELECT 1 FROM schema_migrations WHERE version = %s", (path.stem,))
                    if cur.fetchone():
                        continue
                cur.execute(path.read_text())
                applied.append(path.stem)
        except Exception:
            # A SQL file may have opened an explicit transaction before failing.
            cur.execute("ROLLBACK")
            raise
        finally:
            cur.execute("SELECT pg_advisory_unlock(%s)", (LOCK_ID,))
    return applied


def main():
    with psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("POSTGRES_PORT", "15432")),
                         dbname=os.getenv("POSTGRES_DB", "energy"), user=os.getenv("POSTGRES_USER", "energy_local"),
                         password=os.getenv("POSTGRES_PASSWORD", "local_only_change_me"), autocommit=True) as conn:
        print(json.dumps({"applied": apply_migrations(conn), "status": "success"}))


if __name__ == "__main__":
    main()
