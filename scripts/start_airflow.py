"""Start local Airflow after checking PID files retained by its home volume."""
import os
from pathlib import Path


PID_FILES = ("airflow-webserver.pid", "airflow-webserver-monitor.pid")


def clear_stale_pids(home: Path, proc: Path = Path("/proc")) -> None:
    for name in PID_FILES:
        path = home / name
        if not path.exists():
            continue
        value = path.read_text().strip()
        if not value.isdigit():
            raise ValueError(f"invalid runtime PID file: {name}")
        command = proc / value / "cmdline"
        if command.exists():
            args = command.read_bytes().replace(b"\0", b" ")
            if b"airflow-webserver" in args or b"airflow webserver" in args:
                raise RuntimeError("an Airflow webserver is already running")
        path.unlink()


if __name__ == "__main__":
    clear_stale_pids(Path(os.environ.get("AIRFLOW_HOME", "/opt/airflow")))
    os.execvp("airflow", ["airflow", "standalone"])
