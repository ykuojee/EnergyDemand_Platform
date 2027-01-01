"""Offline DAG-task contract tests with no Airflow service."""
from types import SimpleNamespace
import pytest

from energy.orchestration import delta_tasks


def test_delta_tasks_pass_verified_ids(monkeypatch):
    bronze, silver, reference = "a" * 64, "b" * 64, "c" * 64
    calls = []
    def run(module, *args):
        calls.append((module, args))
        if module.endswith("delta_bronze"):
            return {"snapshot_id": bronze}
        if module.endswith("delta_bronze_silver"):
            return {"run_id": silver}
        if module.endswith("delta_chain_gold"):
            return {"status": "existing_verified", "counts": {"daily": 1}, "prefix": "test"}
        return {"status": "success", "silver_run_id": silver, "input_rows": 10}
    monkeypatch.setattr(delta_tasks, "run_delta_module", run)
    monkeypatch.setattr(delta_tasks, "run_module", lambda *args: {"snapshot_id": reference})
    ti = SimpleNamespace(xcom_pull=lambda task_ids: {"delta_bronze": bronze, "delta_silver": silver, "reference_silver": reference, "delta_gold": {"status": "existing_verified", "prefix": "test"}}[task_ids])
    assert delta_tasks.bronze() == bronze
    assert delta_tasks.reference() == reference
    assert delta_tasks.silver(ti=ti) == silver
    assert delta_tasks.gold(ti=ti)["status"] == "existing_verified"
    assert calls[-1][1] == ("--silver-run", silver, "--reference", reference)
    assert delta_tasks.warehouse(ti=ti)["input_rows"] == 10
    assert calls[-1][1] == ("--silver-run", silver, "--gold-prefix", "test")


def test_delta_tasks_reject_bad_xcom(monkeypatch):
    monkeypatch.setattr(delta_tasks, "run_delta_module", lambda *args: pytest.fail("must not invoke subprocess"))
    with pytest.raises(ValueError, match="SHA-256"):
        delta_tasks.silver(ti=SimpleNamespace(xcom_pull=lambda **_: "../bad"))
