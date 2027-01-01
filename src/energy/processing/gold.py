"""Coverage-aware Gold aggregates of canonical half-hour Silver observations.

Spark SQL session time zone must be UTC; each valid value represents one
30-minute interval. Days without any records are absent, not zero-filled.
"""
from pyspark.sql import Window, functions as F


def validate_silver(frame):
    """Reject simulated, invalid, off-grid, or duplicate business keys."""
    invalid = frame.filter(
        F.col("dataset_id").isNull() | F.col("event_time_utc").isNull()
        | F.col("demand_mw").isNull() | F.isnan("demand_mw")
        | (F.abs(F.col("demand_mw")) == float("inf")) | (F.col("demand_mw") < 0)
        | F.col("is_simulated").isNull() | F.col("is_simulated")
        | ((F.unix_timestamp("event_time_utc") % 1800) != 0)
    )
    if invalid.limit(1).count():
        raise ValueError("Silver contains invalid, simulated or off-grid observations")
    if frame.groupBy("dataset_id", "event_time_utc").count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError("Silver contains duplicate business keys")


def aggregate_gold(frame):
    """Return hourly, daily, weekly DataFrames with observed coverage.

    Daily and weekly boundaries use Europe/London; hour keys remain UTC to
    distinguish the repeated local hour in autumn. Call validate_silver first.
    """
    local = frame.withColumn("local_time", F.from_utc_timestamp("event_time_utc", "Europe/London"))
    local = local.withColumn("local_date", F.to_date("local_time"))
    hourly = (local.withColumn("hour_start_utc", F.date_trunc("hour", "event_time_utc"))
        .groupBy("dataset_id", "hour_start_utc")
        .agg(F.count("*").alias("observed_slots"), F.avg("demand_mw").alias("mean_mw"),
             F.min("demand_mw").alias("min_mw"), F.max("demand_mw").alias("max_mw"),
             (F.sum("demand_mw") * F.lit(0.5)).alias("energy_mwh"))
        .withColumn("expected_slots", F.lit(2))
        .withColumn("coverage", F.col("observed_slots") / F.col("expected_slots")))
    day_order = Window.partitionBy("dataset_id", "local_date").orderBy(F.col("demand_mw").desc(), F.col("event_time_utc").asc())
    peaks = (local.withColumn("peak_rank", F.row_number().over(day_order)).filter("peak_rank = 1")
             .select("dataset_id", "local_date", F.col("event_time_utc").alias("peak_time_utc")))
    daily = (local.groupBy("dataset_id", "local_date")
        .agg(F.count("*").alias("observed_slots"), F.sum("demand_mw").alias("sum_mw"),
             F.avg("demand_mw").alias("mean_mw"), F.min("demand_mw").alias("min_mw"),
             F.max("demand_mw").alias("max_mw"), (F.sum("demand_mw") * F.lit(0.5)).alias("energy_mwh"))
        .join(peaks, ["dataset_id", "local_date"])
        .withColumn("day_start_utc", F.to_utc_timestamp(F.to_timestamp("local_date"), "Europe/London"))
        .withColumn("next_day_utc", F.to_utc_timestamp(F.to_timestamp(F.date_add("local_date", 1)), "Europe/London"))
        .withColumn("expected_slots", ((F.unix_timestamp("next_day_utc") - F.unix_timestamp("day_start_utc")) / 1800).cast("int"))
        .withColumn("coverage", F.col("observed_slots") / F.col("expected_slots"))
        .drop("day_start_utc", "next_day_utc"))
    # Keep the observed-day coverage as well as the full seven-day denominator.
    weekly = (daily.withColumn("week_start_local", F.to_date(F.date_trunc("week", "local_date")))
        .groupBy("dataset_id", "week_start_local")
        .agg(F.count("*").alias("observed_days"), F.sum("observed_slots").alias("observed_slots"),
             F.sum("expected_slots").alias("expected_slots_observed_days"), F.sum("sum_mw").alias("sum_mw"),
             F.min("min_mw").alias("min_mw"), F.max("max_mw").alias("max_mw"),
             F.sum("energy_mwh").alias("energy_mwh"))
        .withColumn("mean_mw", F.col("sum_mw") / F.col("observed_slots"))
        .withColumn("coverage_observed_days", F.col("observed_slots") / F.col("expected_slots_observed_days"))
        .withColumn("week_start_utc", F.to_utc_timestamp(F.to_timestamp("week_start_local"), "Europe/London"))
        .withColumn("next_week_utc", F.to_utc_timestamp(F.to_timestamp(F.date_add("week_start_local", 7)), "Europe/London"))
        .withColumn("expected_slots_week", ((F.unix_timestamp("next_week_utc") - F.unix_timestamp("week_start_utc")) / 1800).cast("int"))
        .withColumn("coverage_week", F.col("observed_slots") / F.col("expected_slots_week"))
        .drop("week_start_utc", "next_week_utc"))
    return hourly, daily, weekly
