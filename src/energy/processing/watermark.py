"""Deduplicate validated streaming revisions within an event-time watermark.

This local, derived Parquet view is not canonical Silver. The authoritative
reconciliation reads committed MinIO staging without dropping late records.
"""
from __future__ import annotations

import argparse
import fcntl
import json
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T

SCHEMA = T.StructType([
    T.StructField("dataset_id", T.StringType()),
    T.StructField("event_time_utc", T.StringType()),
    T.StructField("publish_time_utc", T.StringType()),
    T.StructField("ingested_at_utc", T.StringType()),
    T.StructField("settlement_date", T.StringType()),
    T.StructField("settlement_period", T.IntegerType()),
    T.StructField("demand_mw", T.DoubleType()),
    T.StructField("payload_hash", T.StringType()),
    T.StructField("source", T.StringType()),
    T.StructField("is_simulated", T.BooleanType()),
    T.StructField("schema_version", T.StringType()),
])


def start_query(spark, input_dir, output_dir, checkpoint, *, mode, hours=24, available_now=False, trigger_seconds=30):
    if mode not in ("real", "replay") or hours < 1 or trigger_seconds < 1:
        raise ValueError("invalid mode, watermark, or trigger")
    for path in (input_dir, output_dir, checkpoint):
        Path(path).mkdir(parents=True, exist_ok=True)
    frame = (spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1)
             .json(str(input_dir)).withColumn("event_time", F.to_timestamp("event_time_utc")))
    frame = frame.filter((F.col("dataset_id") == "ATL") & F.col("event_time").isNotNull()
                         & F.col("payload_hash").isNotNull()
                         & (F.col("schema_version") == "1")
                         & (F.col("source") == ("replay" if mode == "replay" else "rest"))
                         & (F.col("is_simulated") == (mode == "replay")))
    # Hash is part of the key so a new publication/revision is not suppressed.
    deduplicated = (frame.withWatermark("event_time", f"{hours} hours")
                    .dropDuplicatesWithinWatermark(["dataset_id", "event_time_utc", "payload_hash"]))
    writer = (deduplicated.writeStream.format("parquet").outputMode("append")
              .option("path", str(output_dir)).option("checkpointLocation", str(checkpoint)))
    writer = writer.trigger(availableNow=True) if available_now else writer.trigger(processingTime=f"{trigger_seconds} seconds")
    return writer.start()


def report(progress, mode):
    for item in progress:
        if item.get("stateOperators"):
            print(json.dumps({"mode": mode, "batch_id": item["batchId"], "input_rows": item["numInputRows"], "event_time": item.get("eventTime", {}), "state": item["stateOperators"]}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("real", "replay"), required=True)
    parser.add_argument("--root", default="data/structured-watermark")
    parser.add_argument("--input-root", default="data/structured-watermark-input")
    parser.add_argument("--hours", type=int, default=24)
    parser.add_argument("--trigger-seconds", type=int, default=30)
    parser.add_argument("--available-now", action="store_true")
    args = parser.parse_args()
    if args.hours < 1 or args.trigger_seconds < 1:
        parser.error("hours and trigger seconds must be positive")
    root = Path(args.root).resolve() / args.mode
    lock_path = Path(__file__).resolve().parents[3] / "data" / "locks" / f"watermark-{args.mode}.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        os.environ["PYSPARK_PYTHON"] = sys.executable
        spark = (SparkSession.builder.master("local[2]").appName(f"energy-watermark-{args.mode}")
                 .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
                 .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        try:
            query = start_query(spark, Path(args.input_root).resolve() / args.mode, root / "parquet", root / "checkpoint", mode=args.mode, hours=args.hours, available_now=args.available_now, trigger_seconds=args.trigger_seconds)
            last_batch = -1
            while not query.awaitTermination(10):
                fresh = [p for p in query.recentProgress if p["batchId"] > last_batch]
                report(fresh, args.mode)
                if fresh:
                    last_batch = max(p["batchId"] for p in fresh)
            report([p for p in query.recentProgress if p["batchId"] > last_batch], args.mode)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
