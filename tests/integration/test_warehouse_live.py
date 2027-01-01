"""Opt-in PostgreSQL integration using a disposable, isolated schema."""
import os
import uuid
from pathlib import Path

import psycopg
import pytest
from psycopg import sql

from energy.warehouse.loader import load_records
from energy.warehouse.migrate import apply_migrations

pytestmark = pytest.mark.skipif(os.getenv("RUN_POSTGRES_TEST") != "1", reason="requires local PostgreSQL")
ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def connection():
    conn = psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("POSTGRES_PORT", "15432")), dbname=os.getenv("POSTGRES_DB", "energy"), user=os.getenv("POSTGRES_USER", "energy_local"), password=os.getenv("POSTGRES_PASSWORD", "local_only_change_me"), autocommit=True)
    schema = "test_energy_" + uuid.uuid4().hex
    try:
        with conn.cursor() as cur:
            cur.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
            cur.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
        assert apply_migrations(conn) == ["001_warehouse", "002_quality", "003_demand_cube", "004_service_monitor", "005_forecast_publication", "006_forecast_coverage", "007_forecast_horizon", "008_forecast_evaluation"]
        assert apply_migrations(conn) == []
        yield conn
    finally:
        with conn.cursor() as cur:
            cur.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
        conn.close()


def record(event="2025-10-26T00:30:00Z", publish="2025-10-26T02:00:00Z", demand=100.0, hash_char="a"):
    return {"dataset_id": "ATL", "source": "rest", "is_simulated": False,
            "event_time_utc": event, "publish_time_utc": publish, "ingested_at_utc": "2025-10-26T06:00:00Z",
            "demand_mw": demand, "payload_hash": hash_char * 64}


def test_upsert_guards_stale_revisions_and_dst_dimensions(connection):
    load_records(connection, [record(), record(event="2025-10-26T01:30:00Z", demand=200.0)], run_id="first")
    load_records(connection, [record(publish="2025-10-26T03:00:00Z", demand=120.0, hash_char="b")], run_id="new")
    load_records(connection, [record(publish="2025-10-26T01:00:00Z", demand=90.0, hash_char="f")], run_id="old")
    load_records(connection, [record(publish="2025-10-26T03:00:00Z", demand=130.0, hash_char="c")], run_id="tie")
    load_records(connection, [record(publish="2025-10-26T03:00:00Z", demand=125.0, hash_char="b")], run_id="tie_old")
    with connection.cursor() as cur:
        cur.execute("SELECT count(*), min(demand_mw), max(demand_mw), count(DISTINCT time_key) FROM fact_demand")
        assert cur.fetchone() == (2, 130.0, 200.0, 1)
        cur.execute("SELECT observed_slots, expected_slots, energy_mwh, coverage FROM vw_daily_demand")
        count, expected, energy, coverage = cur.fetchone()
        assert (count, expected, energy) == (2, 50, 165.0)
        assert coverage == pytest.approx(2 / 50)
        cur.execute("SELECT count(*) FROM schema_migrations")
        assert cur.fetchone()[0] == 8


def test_cube_preserves_dst_observations_and_weighted_aggregates(connection):
    load_records(connection, [record(demand=100.0),
                              record(event="2025-10-26T01:30:00Z", demand=200.0),
                              record(event="2025-10-26T02:00:00Z", demand=300.0)], run_id="cube")
    with connection.cursor() as cur:
        cur.execute("SELECT observed_slots, mean_mw, observed_energy_mwh FROM vw_demand_cube WHERE cube_level = 'total'")
        assert cur.fetchone() == (3, 200.0, 300.0)
        cur.execute("SELECT local_hour, observed_slots, mean_mw, observed_energy_mwh FROM vw_demand_cube WHERE cube_level = 'year_month_day_hour' ORDER BY local_hour")
        assert cur.fetchall() == [(1, 2, 150.0, 150.0), (2, 1, 300.0, 150.0)]
        cur.execute("SELECT cube_level, count(*) FROM vw_demand_cube GROUP BY cube_level")
        counts = dict(cur.fetchall())
        assert None not in counts and len(counts) == 13
        cur.execute("SELECT sum(observed_slots), sum(observed_energy_mwh) FROM vw_demand_cube WHERE cube_level = 'year_hour' AND year = 2025")
        assert cur.fetchone() == (3, 300.0)


def test_failed_transaction_rolls_back_dimensions_and_facts(connection):
    with connection.cursor() as cur:
        cur.execute("ALTER TABLE fact_demand ADD CONSTRAINT test_max CHECK (demand_mw < 200)")
    with pytest.raises(psycopg.errors.CheckViolation):
        load_records(connection, [record(), record(event="2025-10-26T01:30:00Z", demand=300.0)], run_id="failure")
    with connection.cursor() as cur:
        for table in ("fact_demand", "dim_date", "dim_time"):
            cur.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table)))
            assert cur.fetchone()[0] == 0
        cur.execute("SELECT status, error_type FROM pipeline_runs WHERE run_id = %s", ("failure",))
        assert cur.fetchone() == ("failed", "CheckViolation")


def test_replay_rejected_before_writing(connection):
    with pytest.raises(ValueError, match="real ATL"):
        load_records(connection, [{**record(), "is_simulated": True}], run_id="replay")
    with connection.cursor() as cur:
        cur.execute("SELECT count(*) FROM fact_demand")
        assert cur.fetchone()[0] == 0


def test_delta_snapshot_mismatch_rolls_back_new_facts(connection):
    pytest.importorskip("delta")
    from energy.warehouse.delta_loader import verify_facts
    load_records(connection, [record()], run_id="baseline", verify_before_commit=verify_facts)
    stale = record(publish="2025-10-26T01:00:00Z", demand=90.0, hash_char="f")
    new = record(event="2025-10-26T01:30:00Z", demand=200.0)
    with pytest.raises(ValueError, match="warehouse facts differ"):
        load_records(connection, [stale, new], run_id="mismatch", verify_before_commit=verify_facts)
    with connection.cursor() as cur:
        cur.execute("SELECT count(*), min(demand_mw) FROM fact_demand")
        assert cur.fetchone() == (1, 100.0)
        cur.execute("SELECT status FROM pipeline_runs WHERE run_id = %s", ("mismatch",))
        assert cur.fetchone()[0] == "failed"
