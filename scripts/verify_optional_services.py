"""Extend a verified clean-install project with fresh NiFi/Airflow/MLflow volumes."""
from __future__ import annotations

import argparse
import ipaddress
import json
import os
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

from clean_install import ROOT, last_json, validate_project

OPTIONAL_VOLUMES = ("nifi_", "airflow_", "mlflow_")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--dns-server", type=ipaddress.ip_address)
    parser.add_argument("--resume", action="store_true", help="resume this script's recorded test only")
    parser.add_argument("--use-cached-mlflow", action="store_true",
                        help="verify and tag the existing local MLflow image instead of building it")
    args = parser.parse_args()
    project = validate_project(args.project)
    base_folder = ROOT / "data/clean-installs" / project
    base_result = json.loads((base_folder / "results.json").read_text())
    if base_result.get("project") != project or not any(
            x["step"] == "complete" and x["result"]["status"] == "verified" for x in base_result["events"]):
        raise ValueError("a verified base installation is required")
    folder = base_folder / "optional-services"
    folder.mkdir(exist_ok=args.resume)
    state_path = folder / "results.json"
    if args.resume:
        state = json.loads(state_path.read_text())
        if state.get("project") != project or state.get("initial_optional_volumes") != []:
            raise ValueError("no valid fresh-volume test to resume")
    else:
        state = {"project": project, "events": [], "dag_run_id": "clean-install-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")}
    env = dict(os.environ)
    for line in (ROOT / ".env.example").read_text().splitlines():
        if line and not line.startswith("#"):
            key, value = line.split("=", 1)
            env[key] = value
    for line in (base_folder / "compose.env").read_text().splitlines():
        key, value = line.split("=", 1)
        env[key] = value
    extra = {"services": {
        "airflow": {"image": f"energy-airflow:{project}", "environment": {"AIRFLOW__WEBSERVER__WORKERS": "1"}},
        "mlflow": {"image": f"energy-mlflow:{project}"},
        "nifi-admin": {"image": env["ENERGY_PIPELINE_IMAGE"], "entrypoint": ["python"],
                       "network_mode": "service:nifi", "working_dir": "/opt/energy",
                       "environment": {"NIFI_API_URL": "https://127.0.0.1:8443/nifi-api",
                                       "NIFI_USERNAME": env["NIFI_USERNAME"], "NIFI_PASSWORD": env["NIFI_PASSWORD"]},
                       "volumes": [f"{ROOT / 'scripts'}:/opt/energy/scripts:ro"],
                       "depends_on": {"nifi": {"condition": "service_started"}}, "profiles": ["tools"]}}}
    if args.dns_server:
        for name in ("pipeline", "airflow", "nifi", "mlflow"):
            extra["services"].setdefault(name, {})["dns"] = [str(args.dns_server)]
    override = folder / "compose.json"
    override.write_text(json.dumps(extra, indent=2) + "\n")
    compose = ["docker", "compose", "--project-name", project, "--env-file", str(base_folder / "compose.env"),
               "--file", str(ROOT / "docker-compose.yml"), "--file", str(override)]
    for profile in ("core", "tools", "dashboard", "monitoring", "nifi", "orchestration", "ml"):
        compose.extend(["--profile", profile])

    def save(label, result):
        state["events"] = [x for x in state["events"] if x["step"] != label] + [{"step": label, "result": result}]
        state_path.write_text(json.dumps(state, indent=2) + "\n")
        return result

    def previous(label):
        return next((x["result"] for x in state["events"] if x["step"] == label), None)

    # A resumed invocation must earn its final success again.
    state["events"] = [item for item in state["events"] if item["step"] != "complete"]
    state_path.write_text(json.dumps(state, indent=2) + "\n")

    def command(label, argv, *, structured=False, repeat=False, timeout=1800):
        if previous(label) is not None and not repeat:
            return previous(label)
        print(json.dumps({"step": label, "status": "started"}), flush=True)
        index = len(list(folder.glob(label + "-*.log")))
        log = folder / f"{label}-{index}.log"
        with log.open("w") as output:
            result = subprocess.run(argv, cwd=ROOT, env=env, text=True, stdout=output,
                                    stderr=subprocess.STDOUT, timeout=timeout)
        if result.returncode:
            raise RuntimeError(f"{label} failed; inspect {log.name}")
        value = last_json(log.read_text()) if structured else {"status": "executed"}
        save(label, value)
        print(json.dumps({"step": label, "status": "passed"}), flush=True)
        return value

    def pipeline(label, *argv, **kwargs):
        return command(label, compose + ["run", "--rm", "--no-deps", "-T", "pipeline", *argv], structured=True, **kwargs)

    def admin(label, script, *argv, **kwargs):
        return command(label, compose + ["run", "--rm", "--no-deps", "-T", "nifi-admin",
                                        "/opt/energy/scripts/" + script, *argv], **kwargs)

    started = False
    try:
        if not args.resume:
            output = subprocess.run(["docker", "volume", "ls", "--filter", f"label=com.docker.compose.project={project}",
                                     "--format", "{{.Name}}"], check=True, capture_output=True, text=True).stdout
            optional = [name for name in output.splitlines() if any(name.startswith(project + "_" + prefix) for prefix in OPTIONAL_VOLUMES)]
            if optional:
                raise ValueError("optional service volumes already exist")
            state["initial_optional_volumes"] = []
            save("fresh_optional_storage", {"volumes": 0})
        if args.use_cached_mlflow:
            command("build_airflow", compose + ["build", "airflow"])
            command("cached_mlflow_version", ["docker", "run", "--rm", "--entrypoint", "python",
                    "energy-mlflow:2.22.1-local", "-c", "import json,mlflow;assert mlflow.__version__=='2.22.1';print(json.dumps({'version':mlflow.__version__}))"], structured=True)
            command("cached_mlflow_identity", ["docker", "image", "inspect", "energy-mlflow:2.22.1-local", "--format",
                    '{"id":"{{.Id}}","platform":"{{.Os}}/{{.Architecture}}"}'], structured=True)
            command("tag_mlflow", ["docker", "image", "tag", "energy-mlflow:2.22.1-local", f"energy-mlflow:{project}"])
        else:
            command("build_services", compose + ["build", "airflow", "mlflow"])
        started = True
        command("start_services", compose + ["up", "-d", "--wait", "postgres", "minio", "kafka", "nifi", "mlflow", "airflow"], repeat=True)
        pipeline("response_topic", "-c", "import json,os;from energy.ingestion.nifi_bridge import ensure_response_topic;ensure_response_topic(os.environ['KAFKA_BOOTSTRAP_SERVERS']);print(json.dumps({'status':'ready'}))")
        admin("nifi_configure", "configure_nifi.py")
        for attempt in range(12):
            try:
                before = admin("nifi_before", "inspect_nifi_install.py", structured=True, repeat=True)
                break
            except RuntimeError:
                if attempt == 11:
                    raise
                time.sleep(5)
        if previous("nifi_collect") is None:
            admin("nifi_start", "manage_nifi_pilot.py", "start", repeat=True)
            try:
                response = pipeline("nifi_collect", "-m", "energy.ingestion.nifi_bridge", "--once", timeout=240)
                if response.get("published", 0) < 1:
                    raise ValueError("NiFi produced no real records")
            finally:
                admin("nifi_stop", "manage_nifi_pilot.py", "stop", repeat=True)
        command("spark_nifi", compose + ["run", "--rm", "--no-deps", "-T", "--entrypoint", "spark-submit", "pipeline",
                "--conf", "spark.ui.enabled=false", "--conf", "spark.jars.ivy=/opt/energy/data/ivy-kafka",
                "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7",
                "src/energy/processing/structured_stream.py", "--available-now"])
        pipeline("month_batch", "-m", "energy.ingestion.backfill", "--start", "2025-01-03", "--end", "2025-01-31")
        pipeline("month_bronze", "-m", "energy.ingestion.bronze")
        airflow_probe = "import json;from airflow.models import DagBag;b=DagBag('/opt/airflow/dags',include_examples=False);assert not b.import_errors,str(b.import_errors);assert 'energy_full_manual' in b.dags;print(json.dumps({'status':'verified','dag_ids':sorted(b.dags)}))"
        command("airflow_import", compose + ["exec", "-T", "airflow", "python", "-c", airflow_probe], structured=True)
        pipeline("mlflow_before", "-c", "import json;from mlflow.tracking import MlflowClient;c=MlflowClient(tracking_uri='http://mlflow:5000');e=c.get_experiment_by_name('energy-demand-forecasting');assert e is None;print(json.dumps({'status':'verified','forecast_experiment_absent':True}))")
        command("dag_unpause", compose + ["exec", "-T", "airflow", "airflow", "dags", "unpause", "energy_full_manual"])
        command("dag_trigger", compose + ["exec", "-T", "airflow", "airflow", "dags", "trigger", "energy_full_manual", "--run-id", state["dag_run_id"]])
        dag_probe = ("import json\nfrom airflow.models import DagRun\nfrom airflow.utils.session import create_session\n"
                     "with create_session() as s:\n r=s.query(DagRun).filter_by(dag_id='energy_full_manual',run_id="
                     + repr(state["dag_run_id"]) + ").one_or_none()\n print(json.dumps({'state':r.state if r else None,'tasks':{t.task_id:t.state for t in r.get_task_instances()} if r else {}}))")
        for attempt in range(90):
            progress = command("dag_state", compose + ["exec", "-T", "airflow", "python", "-c", dag_probe], structured=True, repeat=True)
            print(json.dumps({"step": "dag_progress", **progress}), flush=True)
            if progress["state"] == "success":
                break
            if progress["state"] == "failed":
                raise RuntimeError("scheduled DAG failed")
            time.sleep(10)
        else:
            raise TimeoutError("DAG did not finish within the polling window")
        ml_probe = ("import json;from mlflow.tracking import MlflowClient;c=MlflowClient(tracking_uri='http://mlflow:5000');"
                    "e=c.get_experiment_by_name('energy-demand-forecasting');assert e is not None;"
                    "runs=c.search_runs([e.experiment_id],order_by=['attributes.start_time DESC']);assert len(runs)==1;"
                    "r=runs[0];assert r.info.status=='FINISHED';"
                    "print(json.dumps({'run_id':r.info.run_id,'status':r.info.status,'params':r.data.params,'metrics':r.data.metrics}))")
        run = pipeline("mlflow_run", "-c", ml_probe)
        pipeline("mlflow_model", "/opt/energy/scripts/verify_mlflow_model.py", "--run", run["run_id"])
        command("dag_pause", compose + ["exec", "-T", "airflow", "airflow", "dags", "pause", "energy_full_manual"])
        command("stop_persistence", compose + ["stop", "nifi", "airflow", "mlflow"], repeat=True)
        command("restart_services", compose + ["up", "-d", "--wait", "nifi", "airflow", "mlflow"], repeat=True)
        after = admin("nifi_after", "inspect_nifi_install.py", structured=True, repeat=True)
        if (after["group_id"], after["definition_sha256"]) != (before["group_id"], before["definition_sha256"]):
            raise ValueError("NiFi definition changed after restart")
        restored = pipeline("mlflow_restored", "-c", ml_probe, repeat=True)
        if restored != run:
            raise ValueError("MLflow run changed after restart")
        pipeline("model_restored", "/opt/energy/scripts/verify_mlflow_model.py", "--run", run["run_id"], repeat=True)
        restored_dag = command("dag_restored", compose + ["exec", "-T", "airflow", "python", "-c", dag_probe], structured=True, repeat=True)
        if restored_dag["state"] != "success":
            raise ValueError("Airflow history was not preserved")
        save("complete", {"status": "verified", "scope": "fresh optional-service volumes on existing isolated base"})
    finally:
        if started:
            command("stop_final", compose + ["stop"], repeat=True, timeout=180)


if __name__ == "__main__":
    main()
