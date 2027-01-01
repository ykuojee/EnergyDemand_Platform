"""Causal 24-hour-ahead features from observations with known publication time."""
from pyspark.sql import functions as F

FEATURE_SETS = {
    "legacy": ["seasonal_mw", "hour_of_day", "minute_of_hour", "day_of_week"],
    "weekly_calendar": ["seasonal_mw", "weekly_mw", "hour_sin", "hour_cos", "week_sin", "week_cos"],
}


def build_examples(observations, feature_set="legacy"):
    """Join by exact timestamp; never substitute the previous available row.

    A forecast for t is issued at t-24h. The seasonal feature is demand at
    t-48h, usable only if its publication time is at or before the origin.
    Latest-revision snapshots still cannot reconstruct all historical revisions.
    Spark session timezone must be UTC.
    """
    targets = observations.select(
        F.col("event_time_utc").alias("target_time_utc"),
        F.col("publish_time_utc").alias("label_published_utc"),
        F.col("demand_mw").cast("double").alias("label"),
    )
    return build_prediction_inputs(observations, targets, feature_set)


def build_prediction_inputs(observations, targets, feature_set="legacy"):
    """Build identical features for target timestamps without requiring labels.

    Availability is conservatively checked at target minus 24h, including when
    a next-24h forecast is issued later than that per-target reference origin.
    """
    if feature_set not in FEATURE_SETS:
        raise ValueError("unknown feature set")
    target = targets.alias("target")
    past = observations.select(
        F.col("event_time_utc").alias("feature_time_utc"),
        F.col("publish_time_utc").alias("feature_published_utc"),
        F.col("demand_mw").cast("double").alias("seasonal_mw"),
    ).alias("past")
    examples = (target.withColumn("origin_utc", F.expr("target_time_utc - INTERVAL 24 HOURS"))
                .join(past, F.col("feature_time_utc") == F.expr("target_time_utc - INTERVAL 48 HOURS"), "inner")
                .where(F.col("feature_published_utc").isNotNull() &
                       (F.col("feature_published_utc") <= F.col("origin_utc"))))
    local = F.from_utc_timestamp("target_time_utc", "Europe/London")
    examples = (examples.withColumn("hour_of_day", F.hour(local).cast("double"))
            .withColumn("minute_of_hour", F.minute(local).cast("double"))
            .withColumn("day_of_week", F.dayofweek(local).cast("double")))
    if feature_set == "legacy":
        return examples
    weekly = observations.select(
        F.col("event_time_utc").alias("weekly_time_utc"),
        F.col("publish_time_utc").alias("weekly_published_utc"),
        F.col("demand_mw").cast("double").alias("weekly_mw"))
    examples = (examples.join(weekly, F.col("weekly_time_utc") == F.expr("target_time_utc - INTERVAL 168 HOURS"), "inner")
                .where(F.col("weekly_published_utc").isNotNull() &
                       (F.col("weekly_published_utc") <= F.col("origin_utc"))))
    hour_angle = (F.col("hour_of_day") + F.col("minute_of_hour") / 60) * (2 * 3.141592653589793 / 24)
    week_angle = (F.col("day_of_week") - 1) * (2 * 3.141592653589793 / 7)
    return (examples.withColumn("hour_sin", F.sin(hour_angle)).withColumn("hour_cos", F.cos(hour_angle))
            .withColumn("week_sin", F.sin(week_angle)).withColumn("week_cos", F.cos(week_angle)))


def chronological_split(examples, cutoff):
    """Training targets precede cutoff; test origins start at cutoff.

    The 24-hour embargo prevents training labels from overlapping the test
    forecast origin, but this snapshot is not a historical as-of reconstruction.
    """
    boundary = F.lit(cutoff).cast("timestamp")
    return (examples.where((F.col("target_time_utc") < boundary) &
                           F.col("label_published_utc").isNotNull() &
                           (F.col("label_published_utc") <= boundary)),
            examples.where(F.col("origin_utc") >= boundary))
