from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from energy.orchestration import tasks


def test_manual_backfill_requires_valid_dates(monkeypatch):
    calls = []
    monkeypatch.setattr(tasks, "run_module", lambda module, *args: calls.append((module, args)) or {"status": "stored"})
    tasks.ingest(mode="backfill", dag_run=SimpleNamespace(conf={"start": "2025-01-01", "end": "2025-01-08"}))
    assert calls == [("energy.ingestion.backfill", ("--start", "2025-01-01", "--end", "2025-01-08"))]
    with pytest.raises(ValueError):
        tasks.ingest(mode="backfill", dag_run=SimpleNamespace(conf={"start": "2025-01-08", "end": "2025-01-01"}))
    with pytest.raises(ValueError):
        tasks.ingest(mode="backfill", dag_run=SimpleNamespace(conf={"start": "2025-01-01;bad", "end": "2025-01-08"}))


def test_refresh_uses_execution_interval_and_overlap(monkeypatch):
    calls = []
    monkeypatch.setattr(tasks, "run_module", lambda module, *args: calls.append((module, args)) or {})
    monkeypatch.setenv("REFRESH_OVERLAP_HOURS", "48")
    tasks.ingest(mode="refresh", data_interval_end=datetime(2025, 1, 1, 1, tzinfo=timezone.utc))
    assert calls[0][1] == ("--start", "2024-12-30", "--end", "2025-01-02", "--refresh")


def test_silver_id_passed_to_gold_and_warehouse(monkeypatch):
    calls = []
    def invoke(module, *args):
        calls.append((module, args))
        return {"gold_id": "g", "counts": {"daily": 1}} if module.endswith("publish_gold") else {"status": "success"}
    monkeypatch.setattr(tasks, "run_module", invoke)
    ti = SimpleNamespace(xcom_pull=lambda task_ids: "abc" if task_ids == "silver" else None)
    assert tasks.gold(ti=ti)["gold_id"] == "g"
    assert tasks.warehouse(ti=ti)["status"] == "success"
    assert calls[0][1] == ("--snapshot", "abc") and calls[1][1] == ("--snapshot", "abc")
