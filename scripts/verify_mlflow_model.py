"""Reload an MLflow Spark artifact and recompute recorded holdout metrics."""
import argparse
import hashlib
import json
import math
import os
import sys
import tempfile

import mlflow
import psycopg
from mlflow.tracking import MlflowClient
from pyspark.ml import PipelineModel
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.sql import SparkSession, functions as F

from energy.ml.features import build_examples, chronological_split
from energy.ml.train import parse_utc


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", required=True)
    args = parser.parse_args()
    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:15000"))
    client = MlflowClient()
    run = client.get_run(args.run)
    if run.info.status != "FINISHED":
        raise ValueError("MLflow run is not finished")
    params = run.data.params
    start, end, cutoff = (parse_utc(params[name]) for name in ("start_utc", "end_utc", "holdout_cutoff"))
    with psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("POSTGRES_PORT", "15432")),
                         dbname=os.getenv("POSTGRES_DB", "energy"), user=os.getenv("ENERGY_READER_USER", "energy_reader"),
                         password=os.getenv("ENERGY_READER_PASSWORD", "energy_reader_local")) as conn:
        rows = conn.execute("SELECT event_time_utc, publish_time_utc, demand_mw FROM fact_demand WHERE dataset_id = %s AND event_time_utc >= %s AND event_time_utc < %s ORDER BY event_time_utc", ("ATL", start, end)).fetchall()
    digest = hashlib.sha256(json.dumps([(t.isoformat(), p.isoformat() if p else None, d) for t, p, d in rows], separators=(",", ":")).encode()).hexdigest()
    if digest != params["source_sha256"]:
        raise ValueError("warehouse data changed; exact run cannot be reproduced")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (SparkSession.builder.master("local[2]").appName("verify-mlflow-artifact")
             .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    try:
        frame = spark.createDataFrame(rows, "event_time_utc timestamp, publish_time_utc timestamp, demand_mw double")
        _, test = chronological_split(build_examples(frame, params.get("feature_set", "legacy")), cutoff)
        test = test.where(F.col("target_time_utc") < F.lit(end).cast("timestamp"))
        with tempfile.TemporaryDirectory(prefix="verify-mlflow-") as tmp:
            model_path = client.download_artifacts(args.run, "spark_model", tmp)
            predictions = PipelineModel.load(model_path).transform(test)
            evaluator = RegressionEvaluator(labelCol="label", predictionCol="prediction")
            scores = {metric: evaluator.setMetricName(metric).evaluate(predictions) for metric in ("mae", "rmse")}
        for name, value in scores.items():
            key = f"holdout_{params['selected_model']}_{name}_mw"
            if not math.isclose(value, run.data.metrics[key], rel_tol=1e-8, abs_tol=1e-6):
                raise ValueError(f"recomputed {name} differs from MLflow")
        if test.count() != int(run.data.metrics["holdout_test_examples"]):
            raise ValueError("holdout row count differs from MLflow")
        print(json.dumps({"status": "verified", "run_id": args.run, "model": params["selected_model"], "scores_mw": scores, "rows": test.count()}))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
