"""Inspect a stopped local NiFi pilot and fingerprint its persisted definition."""
import hashlib
import json
import os
from urllib.parse import urlparse

import requests
import urllib3

EXPECTED = {"Schedule Elexon request", "Fetch Elexon ATL", "Publish response to Kafka"}


def summarize(group_id, processors, connections=None):
    components = [item["component"] for item in processors]
    if {item["name"] for item in components} != EXPECTED or len(components) != 3:
        raise ValueError("unexpected pilot processors")
    if any(item["state"] != "STOPPED" or item.get("validationStatus") != "VALID" for item in components):
        raise ValueError("pilot is not stopped and valid")
    definition = sorted((item["id"], item["name"], item["type"], item["config"]["properties"])
                        for item in components)
    edges = []
    if connections is not None:
        if len(connections) != 4:
            raise ValueError("unexpected pilot connections")
        edges = sorted((item["component"]["id"], item["component"]["source"]["id"],
                        item["component"]["destination"]["id"], sorted(item["component"]["selectedRelationships"]))
                       for item in connections)
    fingerprint = hashlib.sha256(json.dumps({"processors": definition, "connections": edges}, sort_keys=True).encode()).hexdigest()
    return {"status": "verified", "group_id": group_id, "processors": 3, "state": "STOPPED",
            "connections": len(edges), "definition_sha256": fingerprint}


def main():
    base = os.getenv("NIFI_API_URL", "https://127.0.0.1:18443/nifi-api").rstrip("/")
    parsed = urlparse(base)
    if parsed.scheme != "https" or parsed.hostname not in {"localhost", "127.0.0.1"}:
        raise ValueError("only local NiFi HTTPS is supported")
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    session = requests.Session()
    session.verify = False  # Existing local development certificate policy.
    login = session.post(base + "/access/token", data={"username": os.getenv("NIFI_USERNAME", "energy_local"),
                        "password": os.getenv("NIFI_PASSWORD", "energy_local_change_me")}, timeout=30)
    login.raise_for_status()
    session.headers["Authorization"] = "Bearer " + login.text
    response = session.get(base + "/flow/process-groups/root", timeout=30)
    response.raise_for_status()
    groups = response.json()["processGroupFlow"]["flow"].get("processGroups", [])
    selected = [item for item in groups if item["component"]["name"] == "energy-elexon-pilot-v1"]
    if len(selected) != 1:
        raise ValueError("expected one pilot group")
    group_id = selected[0]["id"]
    response = session.get(base + "/flow/process-groups/" + group_id, timeout=30)
    response.raise_for_status()
    flow = response.json()["processGroupFlow"]["flow"]
    print(json.dumps(summarize(group_id, flow["processors"], flow["connections"])))


if __name__ == "__main__":
    main()
