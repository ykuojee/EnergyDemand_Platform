"""Single-writer guard shared by local and containerized Delta jobs.

This is an advisory session lock, not fencing against lost DB connections or
writers that do not participate in this protocol.
"""
import os
from contextlib import contextmanager

import psycopg

LOCK_KEY = 454548971302187


@contextmanager
def delta_writer_lock():
    """Fail closed if PostgreSQL is unavailable or another writer holds lock."""
    with psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("POSTGRES_PORT", "15432")),
                         dbname=os.getenv("POSTGRES_DB", "energy"), user=os.getenv("POSTGRES_USER", "energy_local"),
                         password=os.getenv("POSTGRES_PASSWORD", "local_only_change_me"), autocommit=True, connect_timeout=5) as conn:
        if not conn.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_KEY,)).fetchone()[0]:
            raise RuntimeError("another Delta writer holds the shared PostgreSQL lock")
        try:
            yield
        finally:
            if not conn.closed:
                conn.execute("SELECT pg_advisory_unlock(%s)", (LOCK_KEY,))
