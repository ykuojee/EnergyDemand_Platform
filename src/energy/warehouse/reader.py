"""Provision a local, least-privilege login for the read-only API."""
import os

import psycopg
from psycopg import sql

TABLES = ("fact_demand", "dim_date", "dim_time", "dim_source", "fact_forecast", "forecast_runs", "forecast_evaluations", "vw_forecast_scores", "fact_alert", "pipeline_runs", "data_quality_metrics", "vw_daily_demand", "vw_hourly_profile", "vw_latest_demand", "vw_forecast_evaluation", "vw_demand_cube", "service_probe_samples")


def main():
    username = os.getenv("ENERGY_READER_USER", "energy_reader")
    password = os.getenv("ENERGY_READER_PASSWORD", "energy_reader_local")
    with psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("POSTGRES_PORT", "15432")), dbname=os.getenv("POSTGRES_DB", "energy"), user=os.getenv("POSTGRES_USER", "energy_local"), password=os.getenv("POSTGRES_PASSWORD", "local_only_change_me")) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolreplication, rolbypassrls FROM pg_roles WHERE rolname = %s", (username,))
            role = cur.fetchone()
            if role is None:
                cur.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {} NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION").format(sql.Identifier(username), sql.Literal(password)))
            elif role != (True, False, False, False, False, False):
                raise ValueError("existing reader role has unexpected privileges; choose a dedicated role")
            cur.execute("SELECT EXISTS (SELECT 1 FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.member WHERE r.rolname = %s)", (username,))
            if cur.fetchone()[0]:
                raise ValueError("reader role has memberships; choose a dedicated role")
            cur.execute(sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(sql.Identifier(username)))
            for table in TABLES:
                cur.execute(sql.SQL("GRANT SELECT ON TABLE public.{} TO {}").format(sql.Identifier(table), sql.Identifier(username)))
                for privilege in ("INSERT", "UPDATE", "DELETE", "TRUNCATE"):
                    cur.execute("SELECT has_table_privilege(%s, %s, %s)", (username, f"public.{table}", privilege))
                    if cur.fetchone()[0]:
                        raise ValueError("reader role has write privileges; choose a dedicated role")
    print("Read-only database role provisioned.")


if __name__ == "__main__":
    main()
