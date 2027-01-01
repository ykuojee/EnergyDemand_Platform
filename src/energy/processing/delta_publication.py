"""Verify or publish a single immutable Delta table without deleting data."""
from delta.tables import DeltaTable

from energy.processing.delta_gold import require_equal


def write_or_verify_table(client, spark, bucket, prefix, expected, label):
    """Resume only committed, identical tables; fail on incomplete objects."""
    path = f"s3a://{bucket}/{prefix}"
    if DeltaTable.isDeltaTable(spark, path):
        reused = True
    else:
        if any(client.list_objects(bucket, prefix=prefix.rstrip("/") + "/", recursive=True)):
            raise ValueError(f"{label} contains incomplete objects; inspect before retry")
        expected.write.format("delta").mode("errorifexists").save(path)
        reused = False
    require_equal(expected, spark.read.format("delta").load(path), f"{label} differs from expected data")
    return reused
