"""Inspect, start, or stop only the local Elexon NiFi pilot group."""
import argparse
import json
import os
from urllib.parse import urlparse

import requests
import urllib3

GROUP_NAME = "energy-elexon-pilot-v1"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["status", "start", "stop"])
    args = parser.parse_args()
    base = os.getenv("NIFI_API_URL", "https://127.0.0.1:18443/nifi-api").rstrip("/")
    parsed = urlparse(base)
    if parsed.scheme != "https" or parsed.hostname not in {"127.0.0.1", "localhost"}:
        raise ValueError("pilot permits only local HTTPS NiFi")
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    session = requests.Session()
    session.verify = False  # Self-signed NiFi development certificate; localhost only.
    response = session.post(base + "/access/token", data={"username": os.getenv("NIFI_USERNAME", "energy_local"), "password": os.getenv("NIFI_PASSWORD", "energy_local_change_me")}, timeout=30)
    response.raise_for_status()
    session.headers["Authorization"] = "Bearer " + response.text
    root_response = session.get(base + "/flow/process-groups/root", timeout=30)
    root_response.raise_for_status()
    flow = root_response.json()["processGroupFlow"]["flow"]
    matches = [x for x in flow.get("processGroups", []) if x["component"]["name"] == GROUP_NAME]
    if len(matches) != 1:
        raise ValueError("expected exactly one pilot process group")
    group_id = matches[0]["id"]
    if args.action != "status":
        session.headers["Request-Token"] = session.cookies.get("__Secure-Request-Token", "")
        response = session.put(base + "/flow/process-groups/" + group_id, json={"id": group_id, "state": "RUNNING" if args.action == "start" else "STOPPED"}, timeout=30)
        response.raise_for_status()
    response = session.get(base + "/flow/process-groups/" + group_id, timeout=30)
    response.raise_for_status()
    processors = response.json()["processGroupFlow"]["flow"]["processors"]
    print(json.dumps({"group": GROUP_NAME, "processors": [{"name": p["component"]["name"], "state": p["component"]["state"], "validation": p["component"].get("validationStatus")} for p in processors]}))


if __name__ == "__main__":
    main()
