"""Offline checks for the provisioned monitoring dashboard contract."""
import json
from pathlib import Path


DASHBOARD = Path(__file__).resolve().parents[2] / "infra/grafana/dashboards/energy-monitoring.json"


def test_dashboard_is_read_only_and_references_the_provisioned_source():
    dashboard = json.loads(DASHBOARD.read_text())
    assert dashboard["uid"] == "energy-monitoring"
    assert len({panel["id"] for panel in dashboard["panels"]}) == len(dashboard["panels"])
    for panel in dashboard["panels"]:
        assert panel["datasource"]["uid"] == "energy-postgres"
        for target in panel["targets"]:
            assert target["rawSql"].lstrip().upper().startswith("SELECT ")


def test_rolling_coverage_and_missing_share_bounds():
    dashboard = json.loads(DASHBOARD.read_text())
    panels = {panel["id"]: panel for panel in dashboard["panels"]}
    coverage = panels[2]["targets"][0]["rawSql"]
    missing = panels[3]["targets"][0]["rawSql"]
    assert coverage[coverage.index("FROM fact_demand"):] == missing[missing.index("FROM fact_demand"):]
    assert "336" in coverage and "336" in missing
