"""Train an auditable, local Spark MLlib experiment from real warehouse rows."""
import argparse
import hashlib
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import psycopg
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import SparkSession, functions as F

from energy.ml.features import build_examples, chronological_split


def parse_utc(value):
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None or result.utcoffset() is None:
        raise argparse.ArgumentTypeError("timestamp must include a timezone")
    return result.astimezone(timezone.utc)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", required=True, type=parse_utc)
    parser.add_argument("--end", required=True, type=parse_utc)
    parser.add_argument("--cutoff", required=True, type=parse_utc)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if not args.start < args.cutoff < args.end:
        parser.error("require start < cutoff < end")
    if args.output.exists():
        parser.error("output already exists; choose a new immutable run directory")

    with psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("POSTGRES_PORT", "15432")),
                         dbname=os.getenv("POSTGRES_DB", "energy"), user=os.getenv("ENERGY_READER_USER", "energy_reader"),
                         password=os.getenv("ENERGY_READER_PASSWORD", "energy_reader_local")) as conn:
        rows = conn.execute("SELECT event_time_utc, publish_time_utc, demand_mw FROM fact_demand WHERE dataset_id = %s AND event_time_utc >= %s AND event_time_utc < %s ORDER BY event_time_utc", ("ATL", args.start, args.end)).fetchall()
    if not rows:
        raise ValueError("no warehouse observations in requested interval")
    digest = hashlib.sha256(json.dumps([(t.isoformat(), p.isoformat() if p else None, d) for t, p, d in rows], separators=(",", ":")).encode()).hexdigest()
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (SparkSession.builder.appName("energy-forecast-experiment").master("local[2]")
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2").getOrCreate())
    try:
        data = spark.createDataFrame(rows, "event_time_utc timestamp, publish_time_utc timestamp, demand_mw double")
        examples = build_examples(data).cache()
        train, test = chronological_split(examples, args.cutoff)
        train, test = train.cache(), test.cache()
        n_train, n_test = train.count(), test.count()
        if n_train < 100 or n_test < 48:
            raise ValueError(f"insufficient eligible examples: train={n_train}, test={n_test}; require 100 and 48")
        pipeline = Pipeline(stages=[VectorAssembler(inputCols=["seasonal_mw", "hour_of_day", "minute_of_hour", "day_of_week"], outputCol="features"),
                                    LinearRegression(featuresCol="features", labelCol="label", predictionCol="prediction", maxIter=50, regParam=0.1)])
        model = pipeline.fit(train)
        predictions = model.transform(test).cache()
        evaluator = RegressionEvaluator(labelCol="label", predictionCol="prediction")
        def scores(frame):
            return {name: evaluator.setMetricName(name).evaluate(frame) for name in ("mae", "rmse")}
        baseline = scores(predictions.withColumn("prediction", F.col("seasonal_mw")))
        result = {"source": "PostgreSQL fact_demand ATL, latest-revision snapshot", "dataset_sha256": digest,
                  "source_rows": len(rows), "start_utc": args.start.isoformat(), "end_utc": args.end.isoformat(),
                  "cutoff_utc": args.cutoff.isoformat(), "train_examples": n_train, "test_examples": n_test,
                  "horizon_hours": 24, "feature_lag_from_target_hours": 48,
                  "model": "Spark MLlib LinearRegression", "model_metrics_mw": scores(predictions),
                  "baseline": "demand at target minus 48 hours", "baseline_metrics_mw": baseline,
                  "warning": "Latest revisions are not a complete historical as-of dataset; scores are retrospective and not a production performance claim."}
        args.output.mkdir(parents=True, exist_ok=False)
        model.write().save(str(args.output / "model"))
        (args.output / "metrics.json").write_text(json.dumps(result, indent=2) + "\n")
        print(json.dumps(result, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
