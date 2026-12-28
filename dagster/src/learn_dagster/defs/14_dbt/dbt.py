"""14장: dagster-dbt. dbt 프로젝트(dbt_project/) 의 모델을 asset 으로, 테스트를 asset check 로, source 를 Dagster asset 에 연결한다."""
import json
import os
from pathlib import Path

import dagster as dg
import duckdb
from dagster_dbt import (
    DagsterDbtTranslator,
    DagsterDbtTranslatorSettings,
    DbtCliResource,
    DbtProject,
    build_schedule_from_dbt_selection,
    dbt_assets,
    get_asset_key_for_model,
    get_asset_key_for_source,
)

TOPIC = Path(__file__).resolve().parents[4]
dbt_project = DbtProject(project_dir=TOPIC / "dbt_project")
dbt_project.prepare_if_dev()                                                                          # dg dev 일 때만 dbt parse 로 manifest 생성
if not dbt_project.manifest_path.exists():
    dbt_project.preparer.prepare(dbt_project)                                                         # 테스트/첫 로드: manifest 가 없으면 만든다

translator = DagsterDbtTranslator(settings=DagsterDbtTranslatorSettings(enable_source_tests_as_checks=True, enable_code_references=True))


def db_path() -> str:
    return os.environ.get("LEARN_DAGSTER_DBT_DB") or str(TOPIC / ".dagster" / "dbt.duckdb")


class DbtConfig(dg.Config):
    full_refresh: bool = False
    fetch_metadata: bool = False                                                                       # fetch_row_counts/fetch_column_metadata 는 같은 프로세스에 DuckDB 어댑터 연결을 남긴다


@dbt_assets(manifest=dbt_project.manifest_path, project=dbt_project, dagster_dbt_translator=translator, exclude="tag:incremental")
def ch14_dbt(context: dg.AssetExecutionContext, dbt: DbtCliResource, config: DbtConfig):
    args = ["build", *(["--full-refresh"] if config.full_refresh else [])]
    events = dbt.cli(args, context=context).stream()
    yield from events.fetch_row_counts().fetch_column_metadata() if config.fetch_metadata else events


DAILY = dg.DailyPartitionsDefinition(start_date="2024-03-01")


@dbt_assets(manifest=dbt_project.manifest_path, project=dbt_project, dagster_dbt_translator=translator, select="tag:incremental", partitions_def=DAILY)
def ch14_dbt_incremental(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    window = context.partition_time_window
    dbt_vars = {"start_date": window.start.strftime("%Y-%m-%d"), "end_date": window.end.strftime("%Y-%m-%d")}
    yield from dbt.cli(["build", "--vars", json.dumps(dbt_vars)], context=context).stream()


@dg.asset(key=get_asset_key_for_source([ch14_dbt], "dagster"), group_name="ch14")
def raw_events() -> dg.MaterializeResult:
    """dbt source 'dagster.raw_events' 를 Dagster 가 만든다 (키는 manifest 에서 가져온다)."""
    rows = [(1, 1, "2024-03-01 09:00:00", "login"), (2, 1, "2024-03-02 09:00:00", "buy"), (3, 2, "2024-03-02 10:00:00", "login"), (4, 3, "2024-03-03 10:00:00", "login")]
    Path(db_path()).parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(db_path()) as con:
        con.execute("create or replace table main.raw_events(event_id integer, customer_id integer, event_at varchar, kind varchar)")
        con.executemany("insert into main.raw_events values (?, ?, ?, ?)", rows)
    return dg.MaterializeResult(metadata={"rows": len(rows)})


@dg.asset(deps=[get_asset_key_for_model([ch14_dbt], "customers")], group_name="ch14")
def ch14_top_customer() -> str:
    with duckdb.connect(db_path()) as con:                                                            # read_only 는 같은 프로세스의 다른 연결과 충돌한다
        return con.execute("select name from main.customers order by paid_amount desc limit 1").fetchone()[0]


ch14_daily_schedule = build_schedule_from_dbt_selection([ch14_dbt], job_name="ch14_daily_dbt_job", cron_schedule="0 7 * * *", dbt_select="tag:daily")


@dg.definitions
def resources():
    return dg.Definitions(resources={"dbt": DbtCliResource(project_dir=dbt_project)})
