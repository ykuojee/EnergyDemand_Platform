"""Opt-in crash test: isolated synthetic bucket, child process group only."""
import os
import select
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest
from minio import Minio


@pytest.mark.skipif(os.getenv("RUN_DELTA_MINIO_TEST") != "1", reason="requires local MinIO, PostgreSQL and Maven jars")
def test_recovery_after_process_termination():
    endpoint = os.getenv("MINIO_ENDPOINT", "localhost:19000").removeprefix("http://")
    client = Minio(endpoint, access_key=os.getenv("MINIO_ROOT_USER", "energy_local"), secret_key=os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me"), secure=False)
    bucket = "energy-recovery-test-" + uuid.uuid4().hex
    client.make_bucket(bucket)
    worker = str(Path(__file__).with_name("delta_recovery_worker.py"))
    proc = None
    try:
        proc = subprocess.Popen([sys.executable, worker, bucket, "interrupt"], stdout=subprocess.PIPE,
                                stderr=subprocess.DEVNULL, text=True, bufsize=1, start_new_session=True)
        deadline = time.monotonic() + 120
        ready = False
        while time.monotonic() < deadline and proc.poll() is None:
            readable, _, _ = select.select([proc.stdout], [], [], 1)
            if readable and proc.stdout.readline().strip() == "READY_TO_INTERRUPT":
                ready = True
                break
        assert ready, "worker did not commit its test table"
        os.killpg(proc.pid, signal.SIGKILL)
        proc.wait(timeout=15)
        proc = None
        resumed = subprocess.run([sys.executable, worker, bucket, "resume"], capture_output=True, text=True, timeout=120)
        assert resumed.returncode == 0, resumed.stderr[-2000:]
        assert "RESUMED_WITHOUT_REWRITE" in resumed.stdout
    finally:
        if proc is not None and proc.poll() is None:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait(timeout=15)
        for item in client.list_objects(bucket, recursive=True):
            client.remove_object(bucket, item.object_name)
        client.remove_bucket(bucket)
