"""Initialize local warehouse roles and storage buckets without sample data."""
import json
import os

from minio import Minio

BUCKETS = ("bronze", "silver", "gold", "quarantine", "delta-lake")


def ensure_buckets(client):
    created = []
    for name in BUCKETS:
        if not client.bucket_exists(name):
            client.make_bucket(name)
            created.append(name)
    return created


def main():
    from energy.processing.delta_worker import connect_database
    from energy.warehouse.migrate import apply_migrations
    from energy.warehouse.reader import main as reader
    from energy.warehouse.monitor_role import main as monitor
    with connect_database() as conn:
        migrations = apply_migrations(conn)
    reader()
    monitor()
    client = Minio(os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://"),
                   access_key=os.getenv("MINIO_ROOT_USER", "energy_local"),
                   secret_key=os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me"), secure=False)
    buckets = ensure_buckets(client)
    print(json.dumps({"status": "initialized", "migrations": migrations, "created_buckets": buckets}))


if __name__ == "__main__":
    main()
