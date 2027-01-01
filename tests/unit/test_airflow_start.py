import importlib.util
from pathlib import Path

import pytest


spec = importlib.util.spec_from_file_location("airflow_start", Path(__file__).resolve().parents[2] / "scripts/start_airflow.py")
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def test_removes_only_runtime_pid_files_with_reused_process_id(tmp_path):
    home, proc = tmp_path / "home", tmp_path / "proc"
    home.mkdir()
    (proc / "46").mkdir(parents=True)
    (proc / "46/cmdline").write_bytes(b"gunicorn: master [gunicorn]\0")
    for name in module.PID_FILES:
        (home / name).write_text("46\n")
    database = home / "airflow.db"
    database.write_bytes(b"preserved")
    module.clear_stale_pids(home, proc)
    assert list(home.iterdir()) == [database]
    assert database.read_bytes() == b"preserved"


def test_refuses_to_remove_active_webserver_pid(tmp_path):
    (tmp_path / "proc/46").mkdir(parents=True)
    (tmp_path / "proc/46/cmdline").write_bytes(b"gunicorn: master [airflow-webserver]\0")
    pid = tmp_path / "airflow-webserver.pid"
    pid.write_text("46\n")
    with pytest.raises(RuntimeError, match="already running"):
        module.clear_stale_pids(tmp_path, tmp_path / "proc")
    assert pid.exists()


def test_rejects_invalid_pid_without_removing_it(tmp_path):
    pid = tmp_path / "airflow-webserver.pid"
    pid.write_text("invalid")
    with pytest.raises(ValueError, match="invalid runtime PID"):
        module.clear_stale_pids(tmp_path, tmp_path / "proc")
    assert pid.exists()
