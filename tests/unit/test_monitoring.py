from urllib.error import HTTPError, URLError

from energy.monitoring import probes


def test_tcp_probe_distinguishes_reachable_and_unreachable(monkeypatch):
    class Connection:
        def __enter__(self): return self
        def __exit__(self, *args): pass
    monkeypatch.setattr(probes.socket, "create_connection", lambda *args, **kwargs: Connection())
    assert probes.tcp_probe("kafka_tcp", "kafka", 9092)[2] == "reachable"
    def fail(*args, **kwargs):
        raise OSError("unavailable")
    monkeypatch.setattr(probes.socket, "create_connection", fail)
    assert probes.tcp_probe("kafka_tcp", "kafka", 9092)[2] == "unreachable"


def test_http_probe_and_scheduler_failure_states(monkeypatch):
    class Response:
        status = 200
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def read(self, size): return b'{"scheduler":{"status":"healthy"}}'
    monkeypatch.setattr(probes, "urlopen", lambda *args, **kwargs: Response())
    result, body = probes.http_probe("airflow_web", "http://airflow/health")
    assert result[2] == "reachable" and probes.scheduler_probe(body)[2] == "healthy"
    assert probes.scheduler_probe(b'{"scheduler":{"status":"unhealthy"}}')[2] == "unhealthy"
    assert probes.scheduler_probe(b'{}')[2] == "unknown"
    assert probes.scheduler_probe(None)[2] == "unknown"
    def http_error(*args, **kwargs):
        raise HTTPError("http://local", 503, "error", None, None)
    monkeypatch.setattr(probes, "urlopen", http_error)
    assert probes.http_probe("api_ready", "http://api/ready")[0][2] == "unhealthy"
    def offline(*args, **kwargs):
        raise URLError("offline")
    monkeypatch.setattr(probes, "urlopen", offline)
    assert probes.http_probe("api_ready", "http://api/ready")[0][2] == "unreachable"


def test_spark_state_is_never_assumed_healthy(monkeypatch):
    monkeypatch.setattr(probes, "tcp_probe", lambda service, host, port: (service, "tcp", "unreachable", "offline"))
    monkeypatch.setattr(probes, "http_probe", lambda service, url: ((service, "http", "unreachable", "offline"), None))
    rows = probes.collect()
    assert len(rows) == 9
    assert next(row for row in rows if row[0] == "spark_streaming")[2] == "unknown"
    assert next(row for row in rows if row[0] == "airflow_scheduler")[2] == "unknown"
