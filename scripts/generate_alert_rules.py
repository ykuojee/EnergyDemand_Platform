"""Generate versioned Grafana alert definitions backed by real warehouse state."""
import json
from pathlib import Path

RULES = [
    ("energy-data-stale", "Energy observations stale", """SELECT CASE WHEN max(event_time_utc) IS NULL
        OR max(event_time_utc)>now()+interval '30 minutes'
        OR max(event_time_utc)<now()-interval '90 minutes' THEN 1.0 ELSE 0.0 END AS value
        FROM fact_demand WHERE dataset_id='ATL'""", "warning", "Latest observation missing, in the future, or older than 90 minutes."),
    ("energy-service-down", "Essential Energy service unavailable", """SELECT count(*)::double precision AS value
        FROM (VALUES ('api_ready'),('minio_ready'),('mlflow_http'),('kafka_tcp'),('airflow_web')) expected(service)
        LEFT JOIN LATERAL (SELECT state,observed_at_utc FROM service_probe_samples s
            WHERE s.service=expected.service ORDER BY observed_at_utc DESC LIMIT 1) latest ON true
        WHERE latest.state IS NULL OR latest.state NOT IN ('reachable','healthy')
            OR latest.observed_at_utc<now()-interval '2 minutes'""", "critical", "At least one essential service is unavailable, unknown, or has stale probes. Kafka is a TCP observation only."),
    ("energy-cycle-failed", "Energy automatic forecast cycle failed", """SELECT CASE WHEN status='success' AND started_at_utc>now()-interval '90 minutes' THEN 0.0
        WHEN status='running' AND started_at_utc>now()-interval '25 minutes' THEN 0.0 ELSE 1.0 END AS value
        FROM (SELECT status,started_at_utc FROM pipeline_runs WHERE pipeline='forecast_cycle'
            UNION ALL SELECT 'missing', '-infinity'::timestamptz) runs ORDER BY started_at_utc DESC LIMIT 1""", "critical", "Latest cycle failed, ran over 25 minutes, or has not started within 90 minutes."),
    ("energy-forecast-expired", "Energy forecast horizon expired", """SELECT CASE WHEN max(f.target_time_utc)>now() THEN 0.0 ELSE 1.0 END AS value
        FROM fact_forecast f JOIN forecast_runs r USING(model_version,forecast_origin_utc)""", "warning", "No published target remains in the future."),
    ("energy-forecast-partial", "Energy forecast input coverage incomplete", """SELECT CASE WHEN published_slots<expected_slots THEN 1.0 ELSE 0.0 END AS value
        FROM forecast_runs ORDER BY forecast_origin_utc DESC,model_version LIMIT 1""", "warning", "Latest experimental forecast lacks some required historical inputs; gaps are not imputed."),
]


def configuration():
    rules = []
    for uid, title, query, severity, summary in RULES:
        rules.append({"uid": uid, "title": title, "condition": "B", "for": "1m", "noDataState": "Alerting",
                      "execErrState": "Alerting", "isPaused": False, "labels": {"project": "energy", "severity": severity},
                      "annotations": {"summary": summary}, "data": [
            {"refId": "A", "relativeTimeRange": {"from": 300, "to": 0}, "datasourceUid": "energy-postgres",
             "model": {"refId": "A", "datasource": {"type": "postgres", "uid": "energy-postgres"},
                       "rawSql": query, "format": "table", "rawQuery": True, "intervalMs": 1000, "maxDataPoints": 43200}},
            {"refId": "B", "relativeTimeRange": {"from": 0, "to": 0}, "datasourceUid": "__expr__",
             "model": {"refId": "B", "type": "classic_conditions", "datasource": {"type": "__expr__", "uid": "__expr__"},
                       "conditions": [{"evaluator": {"params": [0], "type": "gt"}, "operator": {"type": "and"},
                                       "query": {"params": ["A"]}, "reducer": {"type": "last", "params": []}, "type": "query"}]}}
        ]})
    return {"apiVersion": 1, "groups": [{"orgId": 1, "name": "Energy operational alerts", "folder": "Energy", "interval": "1m", "rules": rules}]}


if __name__ == "__main__":
    path = Path(__file__).resolve().parents[1] / "infra/grafana/provisioning/alerting/energy.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(configuration(), indent=2) + "\n")
