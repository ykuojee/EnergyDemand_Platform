"""Publish next-24h forecasts from a finished MLflow run, with explicit coverage."""
import argparse
import json
import os
import re
import sys
import tempfile
from datetime import datetime, timedelta, timezone

import mlflow
import psycopg
from mlflow.tracking import MlflowClient
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession

from energy.ml.features import FEATURE_SETS, build_prediction_inputs
from energy.ml.forecasting import forecast_targets, publish_forecast, snapshot_digest
from energy.ml.train import parse_utc


def connect(*, reader=False):
    return psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"),
        port=int(os.getenv("POSTGRES_PORT", "15432")), dbname=os.getenv("POSTGRES_DB", "energy"),
        user=os.getenv("ENERGY_READER_USER" if reader else "POSTGRES_USER", "energy_reader" if reader else "energy_local"),
        password=os.getenv("ENERGY_READER_PASSWORD" if reader else "POSTGRES_PASSWORD", "energy_reader_local" if reader else "local_only_change_me"),
        autocommit=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", required=True)
    parser.add_argument("--allow-partial", action="store_true", help="publish only eligible targets and expose missing coverage")
    parser.add_argument("--request-id", help="idempotency key for a scheduled cycle")
    args = parser.parse_args()
    if not re.fullmatch(r"[0-9a-f]{32}", args.run):
        parser.error("a finished MLflow run id is required")
    if args.request_id:
        if len(args.request_id) > 200:
            parser.error("request id is too long")
        with connect(reader=True) as conn:
            existing = conn.execute("SELECT model_version,forecast_origin_utc,published_slots FROM forecast_runs WHERE request_id=%s",
                                    (args.request_id,)).fetchone()
        if existing:
            if existing[0] != "mlflow:" + args.run:
                raise ValueError("request id already belongs to another model")
            print(json.dumps({"status": "unchanged", "model_version": existing[0],
                              "forecast_origin_utc": existing[1].isoformat(), "rows": existing[2]}))
            return
    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:15000"))
    client = MlflowClient()
    run = client.get_run(args.run)
    params = run.data.params
    profile = params.get("feature_set", "legacy")
    if run.info.status != "FINISHED" or profile not in FEATURE_SETS:
        raise ValueError("unsupported or unfinished MLflow model")
    if params.get("features") != ",".join(FEATURE_SETS[profile]):
        raise ValueError("model feature contract differs from runtime")
    origin = datetime.now(timezone.utc)
    training_end, evaluation_end = (parse_utc(params[name]) for name in ("holdout_cutoff", "end_utc"))
    if max(training_end, evaluation_end) > origin:
        raise ValueError("model training or evaluation includes future data")
    targets = forecast_targets(origin)
    with connect(reader=True) as conn:
        rows = conn.execute("""SELECT event_time_utc,publish_time_utc,demand_mw FROM fact_demand
            WHERE dataset_id='ATL' AND event_time_utc >= %s AND event_time_utc <= %s
            AND publish_time_utc <= %s ORDER BY event_time_utc""",
            (targets[0] - timedelta(hours=168), targets[-1] - timedelta(hours=48), origin)).fetchall()
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (SparkSession.builder.master("local[2]").appName("energy-experimental-forecast")
             .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    try:
        observations = spark.createDataFrame(rows, "event_time_utc timestamp, publish_time_utc timestamp, demand_mw double")
        target_frame = spark.createDataFrame([(t,) for t in targets], "target_time_utc timestamp")
        inputs = build_prediction_inputs(observations, target_frame, profile).cache()
        input_rows = inputs.orderBy("target_time_utc").collect()
        if not input_rows or (len(input_rows) != 48 and not args.allow_partial):
            raise ValueError(f"missing or unpublished inputs: eligible={len(input_rows)}/48; no forecast published")
        # PySpark collect() returns naive timestamps in the Python host timezone.
        # Convert those instants; attaching UTC would shift summer-time targets.
        snapshot = json.loads(json.dumps([row.asDict() for row in input_rows], default=lambda value: value.astimezone(timezone.utc).isoformat()))
        with tempfile.TemporaryDirectory(prefix="energy-predict-") as tmp:
            path = client.download_artifacts(args.run, "spark_model", tmp)
            model = PipelineModel.load(path)
            if model.stages[0].getInputCols() != FEATURE_SETS[profile]:
                raise ValueError("serialized model feature contract differs from runtime")
            predictions = [(row.target_time_utc.astimezone(timezone.utc), float(row.prediction))
                           for row in model.transform(inputs).select("target_time_utc", "prediction").orderBy("target_time_utc").collect()]
        metadata = {"model_version": "mlflow:" + args.run, "forecast_origin_utc": origin,
                    "generated_at_utc": datetime.now(timezone.utc), "feature_set": profile,
                    "source_sha256": snapshot_digest(snapshot), "inputs_snapshot": snapshot,
                    "model_source_sha256": params["source_sha256"], "model_training_end_utc": training_end,
                    "model_evaluation_end_utc": evaluation_end, "allow_partial": args.allow_partial,
                    "request_id": args.request_id}
        with connect() as conn:
            status = publish_forecast(conn, metadata, predictions)
        print(json.dumps({"status": status, "mode": "experimental_forecast", "model_version": metadata["model_version"],
                          "forecast_origin_utc": origin.isoformat(), "generated_at_utc": metadata["generated_at_utc"].isoformat(),
                          "source_sha256": metadata["source_sha256"], "rows": len(predictions),
                          "expected_slots": 48, "coverage": len(predictions) / 48,
                          "first_target_utc": targets[0].isoformat(), "last_target_utc": targets[-1].isoformat()}))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
