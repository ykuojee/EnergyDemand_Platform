"""Create a stopped, local NiFi Elexon-to-Kafka pilot; never modify existing groups."""
import os
from urllib.parse import urlparse

import requests
import urllib3


GROUP_NAME = "energy-elexon-pilot-v1"
TOPIC = "energy.elexon.responses.v1"


def main():
    base = os.getenv("NIFI_API_URL", "https://127.0.0.1:18443/nifi-api").rstrip("/")
    parsed = urlparse(base)
    if parsed.scheme != "https" or parsed.hostname not in {"127.0.0.1", "localhost"}:
        raise ValueError("pilot permits only local HTTPS NiFi")
    username = os.getenv("NIFI_USERNAME", "energy_local")
    password = os.getenv("NIFI_PASSWORD", "energy_local_change_me")
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    session = requests.Session()
    session.verify = False  # NiFi's development certificate is self-signed; localhost only.

    def call(method, path, **kwargs):
        token = session.cookies.get("__Secure-Request-Token")
        if token:
            session.headers["Request-Token"] = token
        response = session.request(method, base + path, timeout=30, **kwargs)
        if not response.ok:
            raise RuntimeError(f"NiFi API {method} {path} failed with HTTP {response.status_code}")
        return response.json() if response.content else None

    login = session.post(base + "/access/token", data={"username": username, "password": password}, timeout=30)
    if not login.ok:
        raise RuntimeError(f"NiFi login failed with HTTP {login.status_code}")
    session.headers["Authorization"] = "Bearer " + login.text
    root = call("GET", "/flow/process-groups/root")["processGroupFlow"]["id"]
    flow = call("GET", "/flow/process-groups/" + root)["processGroupFlow"]["flow"]
    if any(item["component"]["name"] == GROUP_NAME for item in flow.get("processGroups", [])):
        raise ValueError("pilot group already exists; inspect it instead of replacing it")
    group = call("POST", f"/process-groups/{root}/process-groups", json={"revision": {"version": 0}, "component": {"name": GROUP_NAME, "position": {"x": 100, "y": 100}}})["id"]

    def processor(name, kind, position, properties, terminate, period="0 sec"):
        item = call("POST", f"/process-groups/{group}/processors", json={"revision": {"version": 0}, "component": {"type": kind, "name": name, "position": position}})
        component = item["component"]
        component["config"]["properties"].update(properties)
        component["config"]["autoTerminatedRelationships"] = terminate
        component["config"]["schedulingPeriod"] = period
        return call("PUT", "/processors/" + item["id"], json={"revision": item["revision"], "component": component})

    generate = processor("Schedule Elexon request", "org.apache.nifi.processors.standard.GenerateFlowFile", {"x": 0, "y": 0}, {"File Size": "0 B"}, [], "120 sec")
    url = ('https://data.elexon.co.uk/bmrs/api/v1/demand/actual/total?from=${now():toNumber():minus(172800000):toDate():format("yyyy-MM-dd", "UTC")}'
           '&to=${now():toNumber():plus(86400000):toDate():format("yyyy-MM-dd", "UTC")}&format=json')
    invoke = processor("Fetch Elexon ATL", "org.apache.nifi.processors.standard.InvokeHTTP", {"x": 350, "y": 0}, {"HTTP Method": "GET", "Remote URL": url}, ["Original"])
    publish = processor("Publish response to Kafka", "org.apache.nifi.processors.kafka.pubsub.PublishKafka_2_6", {"x": 700, "y": 0}, {"bootstrap.servers": "kafka:9092", "topic": TOPIC, "Failure Strategy": "Rollback"}, ["success"])

    def connect(source, target, relationships):
        return call("POST", f"/process-groups/{group}/connections", json={"revision": {"version": 0}, "component": {"source": {"id": source["id"], "groupId": group, "type": "PROCESSOR"}, "destination": {"id": target["id"], "groupId": group, "type": "PROCESSOR"}, "selectedRelationships": relationships, "backPressureObjectThreshold": 1000}})

    connect(generate, invoke, ["success"])
    connect(invoke, publish, ["Response"])
    connect(invoke, invoke, ["Retry", "No Retry", "Failure"])
    connect(publish, publish, ["failure"])
    print(f"Created stopped NiFi process group {GROUP_NAME} ({group}); inspect validation before starting.")


if __name__ == "__main__":
    main()
