"""Spark transformations for the Elexon ATL single-series contract."""
from pyspark.sql import Window, functions as F


def validate_atl(frame):
    """Return all valid revisions and invalid rows. Session timezone must be UTC.

    The source endpoint omits a zone identifier, so this is a single-series
    candidate and must not be combined with an independently zoned dataset.
    The 6.1.a total-load unit is MW; zone identity is an explicit source scope.
    """
    if "ingested_at_utc" not in frame.columns:
        frame = frame.withColumn("ingested_at_utc", F.lit(None).cast("string"))
    if "payload_hash" not in frame.columns:
        frame = frame.withColumn("payload_hash", F.sha2(F.to_json(F.struct("startTime", "publishTime", "settlementDate", "settlementPeriod", "quantity")), 256))
    if "_malformed_row" not in frame.columns:
        frame = frame.withColumn("_malformed_row", F.lit(False))
    parsed = (frame
        .withColumn("event_time_utc", F.to_timestamp("startTime"))
        .withColumn("publish_time_utc", F.to_timestamp("publishTime"))
        .withColumn("settlement_date", F.to_date("settlementDate"))
        .withColumn("settlement_period", F.col("settlementPeriod").cast("int"))
        .withColumn("quantity", F.col("quantity").cast("double"))
        .withColumn("settlement_midnight_utc", F.to_utc_timestamp(F.to_timestamp("settlement_date"), "Europe/London"))
        .withColumn("ingested_at_utc", F.to_timestamp("ingested_at_utc"))
        .withColumn("quality_reason", F.when(F.col("_malformed_row") == True, "non_object_row")
            .when(F.col("event_time_utc").isNull() | ~F.col("startTime").cast("string").rlike(r"(Z|[+-]\d{2}:\d{2})$"), "invalid_event_time")
            .when(F.col("publishTime").isNotNull() & (F.col("publish_time_utc").isNull() | ~F.col("publishTime").cast("string").rlike(r"(Z|[+-]\d{2}:\d{2})$")), "invalid_publish_time")
            .when(F.col("settlement_date").isNull(), "invalid_settlement_date")
            .when(F.col("settlement_period").isNull() | ~F.col("settlement_period").between(1, 50), "invalid_settlement_period")
            .when(F.col("settlementPeriod").cast("double") != F.col("settlement_period"), "invalid_settlement_period")
            .when((F.unix_timestamp("event_time_utc") % 1800) != 0, "off_grid_event_time")
            .when(F.to_date(F.from_utc_timestamp("event_time_utc", "Europe/London")) != F.col("settlement_date"), "settlement_date_mismatch")
            .when(((F.unix_timestamp("event_time_utc") - F.unix_timestamp("settlement_midnight_utc")) / 1800 + 1) != F.col("settlement_period"), "settlement_period_mismatch")
            .when(F.col("quantity").isNull() | F.isnan("quantity") | (F.abs(F.col("quantity")) == float("inf")), "invalid_quantity")
            .when(F.col("quantity") < 0, "negative_quantity")))
    invalid = parsed.filter(F.col("quality_reason").isNotNull())
    valid = parsed.filter(F.col("quality_reason").isNull())
    return valid, invalid


def normalize_atl(frame):
    """Select the latest revision per event from validated ATL observations."""
    valid, invalid = validate_atl(frame)
    order = Window.partitionBy("event_time_utc").orderBy(F.col("publish_time_utc").desc_nulls_last(), F.col("payload_hash").desc(), F.col("ingested_at_utc").asc_nulls_last())
    latest = (valid.withColumn("revision_rank", F.row_number().over(order)).filter("revision_rank = 1")
        .withColumn("dataset_id", F.lit("ATL"))
        .withColumn("source", F.lit("rest"))
        .withColumn("schema_version", F.lit("1"))
        .withColumn("is_simulated", F.lit(False))
        .withColumn("demand_mw", F.col("quantity"))
        .withColumn("event_date_utc", F.to_date("event_time_utc"))
        .drop("revision_rank", "quality_reason"))
    return latest, invalid
