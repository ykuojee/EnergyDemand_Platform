import importlib.util
from pathlib import Path

spec = importlib.util.spec_from_file_location("energy_alerts", Path(__file__).resolve().parents[2] / "scripts/generate_alert_rules.py")
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def test_alerts_fail_closed_on_missing_or_unreadable_warehouse_and_have_pending_delay():
    rules = module.configuration()["groups"][0]["rules"]
    assert len({row["uid"] for row in rules}) == 5
    assert all(row["noDataState"] == row["execErrState"] == "Alerting" for row in rules)
    assert all(row["for"] == "1m" for row in rules)
    assert {row["labels"]["severity"] for row in rules} == {"warning", "critical"}
