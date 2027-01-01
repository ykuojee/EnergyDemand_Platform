"""Expanding-window MLlib comparison with a final untouched holdout and MLflow."""
import argparse
import hashlib
import json
import math
import os
import sys
import tempfile
from datetime import timedelta
from pathlib import Path

import mlflow
import psycopg
import pyspark
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.sql import SparkSession, functions as F

from energy.ml.features import FEATURE_SETS, build_examples, chronological_split
import energy.ml.features as features_module
import energy.ml.train as train_module
from energy.ml.train import parse_utc

FEATURES = ["seasonal_mw", "hour_of_day", "minute_of_hour", "day_of_week"]
MODELS = ("linear", "random_forest")


def validate_windows(start, end, cutoffs, holdout):
    boundaries = [start, *cutoffs, holdout, end]
    if not cutoffs or any(x.tzinfo is None or x.utcoffset() is None for x in boundaries):
        raise ValueError("timezone-aware boundaries and at least one validation cutoff are required")
    if any(x.minute not in (0, 30) or x.second or x.microsecond for x in boundaries):
        raise ValueError("boundaries must align to half-hour intervals")
    if any(a >= b for a, b in zip(boundaries, boundaries[1:])):
        raise ValueError("boundaries must be strictly increasing")
    if any(b - a <= timedelta(hours=24) for a, b in zip([*cutoffs, holdout], [*cutoffs[1:], holdout, end])):
        raise ValueError("each evaluation window must exceed the 24-hour forecast horizon")


def make_model(name, feature_set="legacy"):
    assembler = VectorAssembler(inputCols=FEATURE_SETS[feature_set], outputCol="features")
    if name == "linear":
        estimator = LinearRegression(featuresCol="features", labelCol="label", predictionCol="prediction", maxIter=50, regParam=0.1)
    elif name == "random_forest":
        estimator = RandomForestRegressor(featuresCol="features", labelCol="label", predictionCol="prediction", numTrees=20, maxDepth=6, seed=42)
    else:
        raise ValueError("unknown model")
    return Pipeline(stages=[assembler, estimator])


def score(frame):
    evaluator = RegressionEvaluator(labelCol="label", predictionCol="prediction")
    scores = {name: evaluator.setMetricName(name).evaluate(frame) for name in ("mae", "rmse")}
    if any(not math.isfinite(value) or value < 0 for value in scores.values()):
        raise ValueError("non-finite or negative evaluation metric")
    return scores


def select_model(folds):
    if not folds or any(fold["test_examples"] < 1 for fold in folds):
        raise ValueError("validation folds must contain observations")
    weights = sum(fold["test_examples"] for fold in folds)
    metrics = {name: sum(fold["models"][name]["mae"] * fold["test_examples"] for fold in folds) / weights for name in MODELS}
    metrics["baseline"] = sum(fold["baseline"]["mae"] * fold["test_examples"] for fold in folds) / weights
    if all("weekly_baseline" in fold for fold in folds):
        metrics["weekly_baseline"] = sum(fold["weekly_baseline"]["mae"] * fold["test_examples"] for fold in folds) / weights
    return min(MODELS, key=lambda name: (metrics[name], name)), metrics


def evaluation_scores(result):
    scores = {"baseline": result["baseline"], **result["models"]}
    if "weekly_baseline" in result:
        scores["weekly_baseline"] = result["weekly_baseline"]
    return scores


def train_and_score(examples, cutoff, end, names=MODELS, feature_set="legacy"):
    train, test = chronological_split(examples, cutoff)
    test = test.where(F.col("target_time_utc") < F.lit(end).cast("timestamp"))
    train, test = train.cache(), test.cache()
    n_train, n_test = train.count(), test.count()
    expected = int((end - cutoff - timedelta(hours=24)).total_seconds() // 1800)
    if n_train < 100 or n_test < 48:
        raise ValueError(f"insufficient eligible examples: train={n_train}, test={n_test}")
    baseline = score(test.withColumn("prediction", F.col("seasonal_mw")))
    models, results = {}, {}
    for name in names:
        model = make_model(name, feature_set).fit(train)
        models[name] = model
        results[name] = score(model.transform(test))
    result = {"cutoff_utc": cutoff.isoformat(), "end_utc": end.isoformat(), "train_examples": n_train,
              "test_examples": n_test, "expected_test_slots": expected,
              "eligible_test_coverage": n_test / expected, "baseline": baseline, "models": results}
    if feature_set == "weekly_calendar":
        result["weekly_baseline"] = score(test.withColumn("prediction", F.col("weekly_mw")))
    train.unpersist()
    test.unpersist()
    return result, models


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=parse_utc, required=True)
    parser.add_argument("--end", type=parse_utc, required=True)
    parser.add_argument("--validation-cutoff", type=parse_utc, action="append", required=True)
    parser.add_argument("--holdout-cutoff", type=parse_utc, required=True)
    parser.add_argument("--feature-set", choices=sorted(FEATURE_SETS), default="legacy")
    args = parser.parse_args()
    validate_windows(args.start, args.end, args.validation_cutoff, args.holdout_cutoff)
    uri = os.getenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:15000")
    mlflow.set_tracking_uri(uri)
    mlflow.set_experiment("energy-demand-forecasting")
    with psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("POSTGRES_PORT", "15432")),
                         dbname=os.getenv("POSTGRES_DB", "energy"), user=os.getenv("ENERGY_READER_USER", "energy_reader"),
                         password=os.getenv("ENERGY_READER_PASSWORD", "energy_reader_local")) as conn:
        rows = conn.execute("SELECT event_time_utc, publish_time_utc, demand_mw FROM fact_demand WHERE dataset_id = %s AND event_time_utc >= %s AND event_time_utc < %s ORDER BY event_time_utc", ("ATL", args.start, args.end)).fetchall()
    if not rows:
        raise ValueError("no real warehouse observations in requested interval")
    digest = hashlib.sha256(json.dumps([(t.isoformat(), p.isoformat() if p else None, d) for t, p, d in rows], separators=(",", ":")).encode()).hexdigest()
    code_digest = hashlib.sha256(Path(__file__).read_bytes() + Path(features_module.__file__).read_bytes() + Path(train_module.__file__).read_bytes()).hexdigest()
    with mlflow.start_run(run_name="expanding-window-24h") as run:
        mlflow.log_params({"start_utc": args.start.isoformat(), "end_utc": args.end.isoformat(),
                           "validation_cutoffs": ",".join(x.isoformat() for x in args.validation_cutoff),
                           "holdout_cutoff": args.holdout_cutoff.isoformat(), "source_sha256": digest,
                           "source_rows": len(rows), "horizon_hours": 24, "feature_lag_hours": 48,
                           "model_candidates": ",".join(MODELS), "selection_metric": "weighted_validation_mae_among_mllib",
                           "feature_set": args.feature_set, "features": ",".join(FEATURE_SETS[args.feature_set]),
                           "weekly_lag_hours": 168 if args.feature_set == "weekly_calendar" else "unused",
                           "linear_max_iter": 50, "linear_reg_param": 0.1,
                           "forest_num_trees": 20, "forest_max_depth": 6, "forest_seed": 42,
                           "spark_version": pyspark.__version__, "mlflow_version": mlflow.__version__, "code_sha256": code_digest})
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        spark = (SparkSession.builder.appName("energy-mlflow-backtest").master("local[2]")
                 .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
                 .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        try:
            frame = spark.createDataFrame(rows, "event_time_utc timestamp, publish_time_utc timestamp, demand_mw double")
            examples = build_examples(frame, args.feature_set).cache()
            cutoffs = args.validation_cutoff
            windows = [*cutoffs[1:], args.holdout_cutoff]
            folds = []
            for index, (cutoff, end) in enumerate(zip(cutoffs, windows), 1):
                result, _ = train_and_score(examples, cutoff, end, feature_set=args.feature_set)
                folds.append(result)
                metrics = {f"fold_{index}_{name}_{metric}_mw": value for name, scores in evaluation_scores(result).items() for metric, value in scores.items()}
                metrics.update({f"fold_{index}_test_examples": result["test_examples"], f"fold_{index}_eligible_coverage": result["eligible_test_coverage"]})
                mlflow.log_metrics(metrics)
            chosen, validation = select_model(folds)
            validation_best = min(validation, key=lambda name: (validation[name], name))
            mlflow.log_metrics({f"validation_weighted_{name}_mae_mw": value for name, value in validation.items()})
            mlflow.log_params({"selected_model": chosen, "selection_scope": "mllib_only_baseline_reported_separately",
                               "validation_best_overall": validation_best, "deployment_status": "not_promoted"})
            holdout, final_models = train_and_score(examples, args.holdout_cutoff, args.end, names=(chosen,), feature_set=args.feature_set)
            mlflow.log_metrics({f"holdout_{name}_{metric}_mw": value for name, scores in evaluation_scores(holdout).items() for metric, value in scores.items()})
            mlflow.log_metrics({"holdout_test_examples": holdout["test_examples"], "holdout_eligible_coverage": holdout["eligible_test_coverage"]})
            result = {"run_id": run.info.run_id, "source_sha256": digest, "code_sha256": code_digest, "source_rows": len(rows),
                      "feature_set": args.feature_set, "validation_folds": folds, "weighted_validation_mae_mw": validation, "selected_model": chosen,
                      "validation_best_overall": validation_best,
                      "holdout": holdout, "warning": "Retrospective latest-revision snapshot; not a historical as-of reconstruction or production performance claim."}
            with tempfile.TemporaryDirectory(prefix="energy-mlflow-") as tmp:
                model_dir = Path(tmp) / "spark_model"
                final_models[chosen].write().save(str(model_dir))
                mlflow.log_artifacts(str(model_dir), artifact_path="spark_model")
                mlflow.log_dict(result, "report.json")
        finally:
            spark.stop()
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
