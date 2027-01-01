"""Airflow wrapper for an explicit, bounded MLflow backtest."""
from datetime import datetime
import re

from energy.orchestration.delta_tasks import run_delta_module

DEFAULT_CONFIG = {
    "start": "2025-01-01T00:00:00Z",
    "end": "2025-01-31T00:30:00Z",
    "validation_cutoffs": ["2025-01-10T00:00:00Z", "2025-01-15T00:00:00Z", "2025-01-20T00:00:00Z"],
    "holdout_cutoff": "2025-01-24T00:00:00Z",
    "feature_set": "legacy",
}


def backtest(*, dag_run=None, **_):
    supplied = dag_run.conf if dag_run and dag_run.conf else {}
    if not isinstance(supplied, dict) or set(supplied) - set(DEFAULT_CONFIG):
        raise ValueError("invalid ML configuration")
    config = {**DEFAULT_CONFIG, **supplied}
    if config["feature_set"] not in ("legacy", "weekly_calendar"):
        raise ValueError("invalid feature set")
    cutoffs = config["validation_cutoffs"]
    if not isinstance(cutoffs, list) or not cutoffs or len(cutoffs) > 10:
        raise ValueError("one to ten validation cutoffs are required")
    values = [config["start"], *cutoffs, config["holdout_cutoff"], config["end"]]
    for value in values:
        if not isinstance(value, str) or len(value) > 40:
            raise ValueError("invalid time boundary")
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            raise ValueError("invalid time boundary") from None
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError("time boundary must include timezone")
    args = ["--start", config["start"], "--end", config["end"]]
    for value in cutoffs:
        args.extend(["--validation-cutoff", value])
    args.extend(["--holdout-cutoff", config["holdout_cutoff"]])
    args.extend(["--feature-set", config["feature_set"]])
    result = run_delta_module("energy.ml.backtest", *args)
    if not re.fullmatch(r"[0-9a-f]{32}", result.get("run_id", "")):
        raise ValueError("MLflow did not return a valid run id")
    return {"run_id": result["run_id"], "selected_model": result["selected_model"],
            "source_sha256": result["source_sha256"], "holdout": result["holdout"]}
