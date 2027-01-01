from datetime import date
from types import SimpleNamespace

import pytest
from energy.orchestration import forecast_tasks as tasks


def test_prediction_uses_explicit_model_and_cycle_id(monkeypatch):
    monkeypatch.setenv("ENERGY_FORECAST_RUN_ID", "a" * 32)
    calls = []
    monkeypatch.setattr(tasks, "run_stage", lambda *args: calls.append(args) or {"rows": 2})
    tasks.predict(dag_run=SimpleNamespace(run_id="scheduled__example"))
    assert calls == [("energy.ml.predict", "--run", "a" * 32, "--allow-partial", "--request-id", "forecast-cycle:scheduled__example")]


def test_missing_model_never_starts_automatic_run(monkeypatch):
    monkeypatch.delenv("ENERGY_FORECAST_RUN_ID", raising=False)
    monkeypatch.setattr(tasks, "update_run", lambda *args: pytest.fail("must not record a successful start"))
    with pytest.raises(ValueError, match="explicit"):
        tasks.begin(dag_run=SimpleNamespace(run_id="test"))


def test_failed_delta_delivery_never_reports_success(monkeypatch):
    monkeypatch.setattr(tasks, "run_stage", lambda *args: {"status": "failed"})
    with pytest.raises(ValueError, match="did not succeed"):
        tasks.deliver()


def test_failure_callback_records_error_type_only(monkeypatch):
    values = []
    monkeypatch.setattr(tasks, "update_run", lambda *args, **kwargs: values.append((args, kwargs)))
    run = SimpleNamespace(run_id="test")
    tasks.failure({"dag_run": run, "exception": RuntimeError("private detail")})
    assert values == [((run, "failed"), {"error": "RuntimeError"})]


def test_cancelled_stage_terminates_its_own_process_group(monkeypatch, tmp_path):
    monkeypatch.setattr(tasks, "PROJECT_ROOT", tmp_path)
    class Process:
        pid = 123456
        calls = 0
        def wait(self, timeout):
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("synthetic cancellation")
            return 0
    process = Process()
    signals = []
    monkeypatch.setattr(tasks.subprocess, "Popen", lambda *args, **kwargs: process)
    monkeypatch.setattr(tasks.os, "killpg", lambda *args: signals.append(args))
    with pytest.raises(RuntimeError, match="synthetic cancellation"):
        tasks.run_stage("energy.synthetic_test_only")
    assert signals == [(process.pid, tasks.signal.SIGTERM)]
