from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

from energy.api.main import app, get_connection


class Cursor:
    def __init__(self, connection): self.conn = connection
    def __enter__(self): return self
    def __exit__(self, *args): pass
    def execute(self, query, params=None): self.conn.queries.append((query, params))
    def fetchone(self): return self.conn.ones.pop(0)
    def fetchall(self): return self.conn.many.pop(0)


class Connection:
    def __init__(self, ones=None, many=None):
        self.ones, self.many, self.queries = ones or [], many or [], []
    def cursor(self): return Cursor(self)


@pytest.fixture
def client():
    yield TestClient(app)
    app.dependency_overrides.clear()


def test_latest_empty_and_stale(client):
    empty = Connection(ones=[None])
    app.dependency_overrides[get_connection] = lambda: empty
    assert client.get("/api/v1/demand/latest").json()["data"] is None
    old = datetime(2025, 1, 1, tzinfo=timezone.utc)
    conn = Connection(ones=[{"dataset_id": "ATL", "event_time_utc": old, "publish_time_utc": old, "ingested_at_utc": old, "demand_mw": 100.0, "source": "rest"}])
    app.dependency_overrides[get_connection] = lambda: conn
    response = client.get("/api/v1/demand/latest")
    assert response.status_code == 200 and response.json()["stale"] is True
    assert response.json()["mode"] == "real"


def test_forecast_coverage_is_current_recheck_and_handles_no_model(client):
    empty = Connection(ones=[None])
    app.dependency_overrides[get_connection] = lambda: empty
    assert client.get('/api/v1/forecasts/input-coverage').json()['data'] is None
    conn = Connection(ones=[{'feature_set': 'weekly_calendar'}], many=[[]])
    app.dependency_overrides[get_connection] = lambda: conn
    response = client.get('/api/v1/forecasts/input-coverage')
    assert response.status_code == 200
    data = response.json()['data']
    assert data['scope'] == 'current_warehouse_recheck'
    assert data['eligible_slots'] == 0 and len(data['targets']) == 48
    assert len(conn.queries) == 2
    assert conn.queries[1][1][0] == 'ATL'


def test_service_status_marks_missing_stale_and_future_probes_unknown(client):
    from datetime import timedelta
    now = datetime.now(timezone.utc)
    samples = [
        {'service':'api_ready','probe_type':'http','state':'reachable','detail':'HTTP 200','observed_at_utc':now},
        {'service':'kafka_tcp','probe_type':'tcp','state':'reachable','detail':'TCP accepted','observed_at_utc':now-timedelta(minutes=3)},
        {'service':'nifi_tcp','probe_type':'tcp','state':'reachable','detail':'TCP accepted','observed_at_utc':now+timedelta(minutes=1)},
    ]
    conn = Connection(many=[samples])
    app.dependency_overrides[get_connection] = lambda: conn
    result = client.get('/api/v1/services/status').json()
    rows = {r['service']:r for r in result['data']}
    assert len(rows) == 9
    assert rows['api_ready']['state'] == 'reachable'
    assert rows['kafka_tcp']['state'] == 'unknown' and rows['kafka_tcp']['reported_state'] == 'reachable'
    assert rows['nifi_tcp']['state'] == 'unknown'
    assert rows['spark_streaming']['state'] == 'unknown' and rows['spark_streaming']['observed_at_utc'] is None
    assert result['scope'] == 'network_and_reported_health_only'


def test_platform_summary_returns_recorded_counts(client):
    conn=Connection(ones=[{'observations':0,'distinct_keys':0,'first_observation_utc':None,'last_observation_utc':None}])
    app.dependency_overrides[get_connection] = lambda: conn
    response=client.get('/api/v1/platform/summary')
    assert response.status_code == 200 and response.json()['data']['observations'] == 0
    assert 'SELECT count(*)' in conn.queries[0][0]


def test_kpis_use_interval_coverage_and_parameterized_queries(client):
    conn = Connection(ones=[{"observed_slots": 2, "mean_mw": 150.0, "min_mw": 100.0, "max_mw": 200.0, "energy_mwh": 150.0}, {"event_time_utc": datetime(2025, 1, 1, 0, 30, tzinfo=timezone.utc)}])
    app.dependency_overrides[get_connection] = lambda: conn
    result = client.get("/api/v1/kpis", params={"start": "2025-01-01T00:00:00Z", "end": "2025-01-01T02:00:00Z"})
    assert result.status_code == 200
    assert result.json()["coverage"] == 0.5 and result.json()["energy_mwh"] == 150.0
    assert conn.queries[0][1][0] == "ATL" and "%s" in conn.queries[0][0]


@pytest.mark.parametrize("start,end", [
    ("2025-01-01T00:00:00", "2025-01-02T00:00:00Z"),
    ("2025-01-02T00:00:00Z", "2025-01-01T00:00:00Z"),
    ("2025-01-01T00:15:00Z", "2025-01-02T00:00:00Z"),
    ("2024-01-01T00:00:00Z", "2026-01-01T00:00:00Z"),
])
def test_invalid_ranges_are_rejected(client, start, end):
    app.dependency_overrides[get_connection] = lambda: Connection()
    assert client.get("/api/v1/kpis", params={"start": start, "end": end}).status_code == 422


def test_history_pagination_and_empty_forecasts(client):
    conn = Connection(ones=[None], many=[[{"demand_mw": 1}, {"demand_mw": 2}]])
    app.dependency_overrides[get_connection] = lambda: conn
    response = client.get("/api/v1/demand/history", params={"start": "2025-01-01T00:00:00Z", "end": "2025-01-01T01:00:00Z", "limit": 1})
    assert response.json()["has_more"] and response.json()["next_offset"] == 1
    assert client.get("/api/v1/forecasts/latest").json()["data"] == []


def test_forecast_response_is_experimental_and_selects_one_model_origin(client):
    origin = datetime(2025, 1, 1, tzinfo=timezone.utc)
    conn = Connection(ones=[{"model_version": "mlflow:test", "forecast_origin_utc": origin,
                            "generated_at_utc": origin, "feature_set": "weekly_calendar", "status": "experimental",
                            "expected_slots": 48}], many=[[{"predicted_mw": 123.0}]])
    app.dependency_overrides[get_connection] = lambda: conn
    result = client.get("/api/v1/forecasts/latest").json()
    assert result["mode"] == "experimental_forecast" and result["expired"] is True
    assert result["run"]["status"] == "experimental"
    assert conn.queries[1][1] == ("mlflow:test", origin, 48)


def test_prospective_evaluation_empty_does_not_invent_metrics(client):
    app.dependency_overrides[get_connection] = lambda: Connection(ones=[None])
    result = client.get("/api/v1/forecasts/evaluation").json()
    assert result["data"] is None and result["points"] == []
    assert result["actual_policy"] == "first_available_frozen"


def test_cube_filters_are_parameterized_and_results_are_bounded(client):
    conn = Connection(many=[[{"year": 2025}, {"year": 2025}]])
    app.dependency_overrides[get_connection] = lambda: conn
    result = client.get("/api/v1/cube", params={"level": "year_month", "year": 2025, "limit": 1})
    assert result.status_code == 200 and result.json()["has_more"] is True
    assert result.json()["timezone"] == "Europe/London"
    assert conn.queries[0][1] == ["year_month", 2025, 2]
    assert "year = %s" in conn.queries[0][0]
    assert client.get("/api/v1/cube", params={"level": "hour", "year": 2025}).status_code == 422
    assert client.get("/api/v1/cube", params={"level": "invalid"}).status_code == 422


def test_catalog_is_available_without_database_and_returns_404_for_unknown(client):
    response = client.get("/api/v1/catalog")
    assert response.status_code == 200 and len(response.json()["assets"]) >= 1
    item = client.get("/api/v1/catalog/demand_cube")
    assert item.status_code == 200 and item.json()["location"] == "public.vw_demand_cube"
    assert client.get("/api/v1/catalog/nonexistent").status_code == 404
