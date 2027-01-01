"""Great Expectations checks for a candidate canonical Silver dataframe."""
import great_expectations as gx


def validate_candidate(frame):
    """Validate a normalized candidate before publication; return summary.

    Row-level quarantine still belongs to normalization; a failing suite must
    prevent a caller from publishing the candidate as Silver.
    """
    context = gx.get_context(mode="ephemeral")
    source = context.data_sources.add_spark(name="silver_candidate")
    asset = source.add_dataframe_asset(name="atl")
    definition = asset.add_batch_definition_whole_dataframe("candidate")
    batch = definition.get_batch(batch_parameters={"dataframe": frame})
    checks = [
        gx.expectations.ExpectTableRowCountToBeBetween(min_value=1),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="event_time_utc"),
        gx.expectations.ExpectColumnValuesToBeUnique(column="event_time_utc"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="demand_mw"),
        gx.expectations.ExpectColumnValuesToBeBetween(column="demand_mw", min_value=0, max_value=float("inf"), strict_max=True),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="dataset_id"),
        gx.expectations.ExpectColumnValuesToBeInSet(column="dataset_id", value_set=["ATL"]),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="is_simulated"),
        gx.expectations.ExpectColumnValuesToBeInSet(column="is_simulated", value_set=[False]),
    ]
    results = []
    for check in checks:
        result = batch.validate(check)
        results.append({"expectation": check.__class__.__name__, "success": bool(result.success)})
    return {"success": all(item["success"] for item in results), "checks": results}
