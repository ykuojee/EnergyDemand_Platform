"""Opt-in cross-host/container test of cooperative PostgreSQL lock."""
import os
import subprocess
import pytest

from energy.processing.delta_lock import delta_writer_lock


@pytest.mark.skipif(os.getenv("RUN_AIRFLOW_LOCK_TEST") != "1", reason="requires local PostgreSQL and running Airflow container")
def test_airflow_and_host_share_delta_lock():
    code = "from energy.processing.delta_lock import delta_writer_lock; exec('with delta_writer_lock():\\n print(\\\"lock acquired\\\")')"
    command = ["docker", "compose", "--profile", "core", "--profile", "orchestration", "exec", "-T", "airflow", "/opt/energy-venv/bin/python", "-c", code]
    with delta_writer_lock():
        blocked = subprocess.run(command, capture_output=True, text=True, timeout=30)
        assert blocked.returncode != 0
        assert "another Delta writer holds" in blocked.stderr
    free = subprocess.run(command, capture_output=True, text=True, timeout=30)
    assert free.returncode == 0, free.stderr
    assert "lock acquired" in free.stdout
