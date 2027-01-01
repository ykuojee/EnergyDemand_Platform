"""Provision a narrowly scoped writer for service probe observations."""
import os

import psycopg
from psycopg import sql


def main():
    username = os.getenv("ENERGY_MONITOR_USER", "energy_monitor")
    password = os.getenv("ENERGY_MONITOR_PASSWORD", "energy_monitor_local")
    if username in {os.getenv("POSTGRES_USER", "energy_local"), os.getenv("ENERGY_READER_USER", "energy_reader")}:
        raise ValueError("monitor requires a dedicated database role")
    with psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("POSTGRES_PORT", "15432")),
                         dbname=os.getenv("POSTGRES_DB", "energy"), user=os.getenv("POSTGRES_USER", "energy_local"),
                         password=os.getenv("POSTGRES_PASSWORD", "local_only_change_me")) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolreplication, rolbypassrls FROM pg_roles WHERE rolname = %s", (username,))
            role = cur.fetchone()
            if role is None:
                cur.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {} NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION").format(sql.Identifier(username), sql.Literal(password)))
            elif role != (True, False, False, False, False, False):
                raise ValueError("existing monitor role has unexpected privileges")
            cur.execute("SELECT EXISTS (SELECT 1 FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.member WHERE r.rolname = %s)", (username,))
            if cur.fetchone()[0]:
                raise ValueError("monitor role has memberships")
            cur.execute("SELECT has_schema_privilege(%s, 'public', 'CREATE')", (username,))
            if cur.fetchone()[0]:
                raise ValueError("monitor role can create objects in public")
            cur.execute("SELECT EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relkind IN ('r','p','v','m') AND ((c.relname <> 'service_probe_samples' AND has_table_privilege(%s, c.oid, 'INSERT')) OR has_table_privilege(%s, c.oid, 'UPDATE') OR has_table_privilege(%s, c.oid, 'DELETE') OR has_table_privilege(%s, c.oid, 'TRUNCATE'))) ", (username,) * 4)
            if cur.fetchone()[0]:
                raise ValueError("monitor role has unexpected write privileges")
            cur.execute(sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(sql.Identifier(username)))
            cur.execute(sql.SQL("GRANT INSERT ON public.service_probe_samples TO {}").format(sql.Identifier(username)))
    print("Monitor insert-only database role provisioned.")


if __name__ == "__main__":
    main()
