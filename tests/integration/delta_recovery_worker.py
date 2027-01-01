"""Child process for the opt-in, synthetic Delta interruption test."""
import argparse
import os
from minio import Minio

from energy.processing.delta_lock import delta_writer_lock
from energy.processing.delta_publication import write_or_verify_table
from energy.processing.delta_silver import create_delta_spark


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("bucket")
    parser.add_argument("mode", choices=["interrupt", "resume"])
    args = parser.parse_args()
    endpoint = os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://")
    access = os.getenv("MINIO_ROOT_USER", "energy_local")
    secret = os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me")
    client = Minio(endpoint, access_key=access, secret_key=secret, secure=False)
    with delta_writer_lock():
        spark = create_delta_spark(endpoint, access, secret, "energy-delta-interruption-test")
        try:
            frame = spark.createDataFrame([(1, "synthetic-test")], "id int, value string")
            reused = write_or_verify_table(client, spark, args.bucket, "recovery/table", frame, "recovery table")
            if args.mode == "interrupt":
                print("READY_TO_INTERRUPT", flush=True)
                # Parent terminates this process group while the shared lock is held.
                import time
                while True:
                    time.sleep(1)
            if not reused:
                raise ValueError("recovery rewrote the already committed Delta table")
            print("RESUMED_WITHOUT_REWRITE", flush=True)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
