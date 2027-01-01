"""Manual Airflow orchestration for the bounded Delta pilot."""
import json
import os
import re
import subprocess

from energy.orchestration.tasks import PROJECT_ROOT, run_module


def run_delta_module(module, *args):
    executable = os.getenv("ENERGY_DELTA_PYTHON", "/opt/energy-venv/bin/python")
    result = subprocess.run([executable, "-m", module, *args], cwd=PROJECT_ROOT,
                            check=True, capture_output=True, text=True)
    lines = [line for line in result.stdout.splitlines() if line.strip()]
    if not lines:
        raise ValueError(f"{module} produced no output")
    return json.loads(lines[-1])


def digest(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
        raise ValueError("expected SHA-256 snapshot id")
    return value


def bronze(**_):
    return digest(run_delta_module("energy.processing.delta_bronze")["snapshot_id"])


def reference(**_):
    return digest(run_module("energy.processing.snapshot", "--include-stream")["snapshot_id"])


def silver(*, ti, **_):
    bronze_id = digest(ti.xcom_pull(task_ids="delta_bronze"))
    return digest(run_delta_module("energy.processing.delta_bronze_silver", "--bronze", bronze_id)["run_id"])


def gold(*, ti, **_):
    silver_id = digest(ti.xcom_pull(task_ids="delta_silver"))
    reference_id = digest(ti.xcom_pull(task_ids="reference_silver"))
    result = run_delta_module("energy.processing.delta_chain_gold", "--silver-run", silver_id, "--reference", reference_id)
    if result.get("status") not in ("stored_and_verified", "existing_verified"):
        raise ValueError("Gold Delta was not verified")
    return {"status": result["status"], "counts": result["counts"], "prefix": result["prefix"]}


def warehouse(*, ti, **_):
    silver_id = digest(ti.xcom_pull(task_ids="delta_silver"))
    gold_result = ti.xcom_pull(task_ids="delta_gold")
    if not isinstance(gold_result, dict) or gold_result.get("status") not in ("stored_and_verified", "existing_verified") or not isinstance(gold_result.get("prefix"), str):
        raise ValueError("missing verified Gold result")
    result = run_delta_module("energy.warehouse.delta_loader", "--silver-run", silver_id, "--gold-prefix", gold_result["prefix"])
    if result.get("status") != "success" or result.get("silver_run_id") != silver_id:
        raise ValueError("Delta warehouse load was not verified")
    return {"status": result["status"], "input_rows": result["input_rows"], "silver_run_id": silver_id}
