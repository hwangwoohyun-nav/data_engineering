import dagster as dg


def summarize(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    return dg.MaterializeResult(metadata={"summary": f"{context.asset_key.to_user_string()} ok"})
