"""Generate Grafana panels for real scheduled cycles and frozen forecast scores."""
import json
from pathlib import Path


def panel(number, title, query, position, kind="table", unit=None):
    return {"id": number, "title": title, "type": kind, "gridPos": position,
            "datasource": {"type": "postgres", "uid": "energy-postgres"},
            "targets": [{"refId": "A", "rawQuery": True, "format": "table", "rawSql": query}],
            "fieldConfig": {"defaults": {"unit": unit or "none"}, "overrides": []},
            "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                        "colorMode": "value", "graphMode": "none", "showHeader": True}}


if __name__ == "__main__":
    def pos(x, y, w, h):
        return {"x": x, "y": y, "w": w, "h": h}
    data = {"uid": "energy-forecast-ops", "title": "Energy Forecast Automation & Evaluation", "schemaVersion": 39,
            "version": 1, "refresh": "30s", "timezone": "utc", "editable": False,
            "time": {"from": "now-2d", "to": "now"}, "tags": ["energy", "forecast", "experimental"],
            "links": [{"title": "Operational alert rules", "url": "/alerting/list"}], "panels": [
        panel(1, "Latest scored forecast MAE · first available actuals", "SELECT mae_mw FROM vw_forecast_scores WHERE scored_slots>0 ORDER BY forecast_origin_utc DESC LIMIT 1", pos(0,0,6,5), "stat", "watt"),
        panel(2, "Matched actuals", "SELECT scored_slots FROM vw_forecast_scores WHERE scored_slots>0 ORDER BY forecast_origin_utc DESC LIMIT 1", pos(6,0,6,5), "stat"),
        panel(3, "Latest forecast coverage", "SELECT published_slots::float/expected_slots FROM forecast_runs ORDER BY forecast_origin_utc DESC LIMIT 1", pos(12,0,6,5), "stat", "percentunit"),
        panel(4, "Seconds since latest automatic cycle", "SELECT extract(epoch FROM now()-max(started_at_utc)) AS seconds FROM pipeline_runs WHERE pipeline='forecast_cycle'", pos(18,0,6,5), "stat", "s"),
        panel(5, "Automatic cycle history", "SELECT run_id,started_at_utc,ended_at_utc,status,row_count,error_type FROM pipeline_runs WHERE pipeline='forecast_cycle' ORDER BY started_at_utc DESC LIMIT 30", pos(0,5,24,8)),
        panel(6, "Prospective error vs frozen-input baselines", "SELECT forecast_origin_utc,model_version,scored_slots,published_slots,mae_mw,rmse_mw,baseline_48h_mae_mw,baseline_weekly_mae_mw,last_evaluated_at_utc FROM vw_forecast_scores ORDER BY forecast_origin_utc DESC LIMIT 30", pos(0,13,24,8)),
        panel(7, "Paired forecasts and observed actuals", "SELECT target_time_utc,forecast_origin_utc,predicted_mw,actual_mw,abs(predicted_mw-actual_mw) AS absolute_error_mw,actual_published_utc,evaluated_at_utc FROM forecast_evaluations ORDER BY target_time_utc DESC LIMIT 100", pos(0,21,24,9))
    ]}
    # Values are already MW; do not use Grafana's watt scaling.
    data["panels"][0]["fieldConfig"]["defaults"]["unit"] = "suffix:MW"
    path = Path(__file__).resolve().parents[1] / "infra/grafana/dashboards/energy-forecast-ops.json"
    path.write_text(json.dumps(data, indent=2) + "\n")
