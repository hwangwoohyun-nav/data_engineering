from dagster_pipes import open_dagster_pipes

with open_dagster_pipes() as ctx:
    ctx.report_asset_materialization(asset_key="ch15_script_table", metadata={"rows": 7})
    ctx.report_asset_check(check_name="ch15_script_table_rows", asset_key="ch15_script_table", passed=True)
