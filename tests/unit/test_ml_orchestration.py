"""Offline Airflow task argument and result checks."""
from types import SimpleNamespace
import pytest

from energy.orchestration import ml_tasks


def test_default_backtest_passes_structured_arguments(monkeypatch):
    calls = []
    def invoke(module, *args):
        calls.append((module, args))
        return {"run_id": "a" * 32, "selected_model": "linear", "source_sha256": "b" * 64, "holdout": {}}
    monkeypatch.setattr(ml_tasks, "run_delta_module", invoke)
    assert ml_tasks.backtest()["run_id"] == "a" * 32
    assert calls[0][0] == "energy.ml.backtest"
    assert calls[0][1].count("--validation-cutoff") == 3


@pytest.mark.parametrize("conf", [{"start": "2025-01-01;bad"}, {"unknown": "x"}, {"validation_cutoffs": []}, {"feature_set": "unknown"}])
def test_invalid_config_is_rejected_without_subprocess(monkeypatch, conf):
    monkeypatch.setattr(ml_tasks, "run_delta_module", lambda *args: pytest.fail("should not run"))
    with pytest.raises(ValueError):
        ml_tasks.backtest(dag_run=SimpleNamespace(conf=conf))


def test_weekly_feature_profile_can_be_selected_in_dag(monkeypatch):
    def invoke(module, *args):
        assert args[args.index("--feature-set") + 1] == "weekly_calendar"
        return {"run_id": "a" * 32, "selected_model": "linear", "source_sha256": "b" * 64, "holdout": {}}
    monkeypatch.setattr(ml_tasks, "run_delta_module", invoke)
    ml_tasks.backtest(dag_run=SimpleNamespace(conf={"feature_set": "weekly_calendar"}))
