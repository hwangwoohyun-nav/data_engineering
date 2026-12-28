"""14장: dagster-dbt — dbt 프로젝트(dbt_project/) 를 asset/check 로 로드하고 build/subset/증분 파티션/메타데이터를 검증한다."""
import os

import dagster as dg
import duckdb
import pytest
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, build_dbt_asset_selection, dbt_assets, get_asset_key_for_model

from .conftest import chapter


@pytest.fixture(scope="module", autouse=True)
def dbt_db(tmp_path_factory):
    path = str(tmp_path_factory.mktemp("dbt") / "dbt.duckdb")
    mp = pytest.MonkeyPatch()
    mp.setenv("LEARN_DAGSTER_DBT_DB", path)                                                            # profiles.yml 과 raw_events/top_customer 가 같은 파일을 본다
    yield path
    mp.undo()


@pytest.fixture(scope="module")
def m():
    return chapter("14_dbt.dbt")


@pytest.fixture(scope="module")
def resources(m):
    return {"dbt": DbtCliResource(project_dir=m.dbt_project)}


def dbt_commands(instance, run_id):
    return [e.user_message for e in instance.all_logs(run_id) if not e.is_dagster_event and e.user_message.startswith("Running dbt command")]


def test_manifest_becomes_assets_and_checks(m):
    A = m.ch14_dbt
    assert sorted(k.to_user_string() for k in A.keys) == ["customers", "order_summary", "raw_customers", "raw_orders", "stg_customers", "stg_events", "stg_orders"]   # seed 도 asset, 증분 모델은 exclude
    assert {k.to_user_string(): sorted(d.to_user_string() for d in A.asset_deps[k]) for k in A.keys} == {
        "raw_customers": [], "raw_orders": [], "stg_customers": ["raw_customers"], "stg_orders": ["raw_orders"], "stg_events": ["dagster/raw_events"],
        "customers": ["stg_customers", "stg_orders"], "order_summary": ["stg_orders"]}                   # ref → 의존, source → <source>/<table>
    specs = {s.key.to_user_string(): s for s in A.specs}
    assert (specs["customers"].group_name, specs["order_summary"].group_name, specs["order_summary"].owners) == ("ch14_marts", "default", ["team:data"])   # meta.dagster.group/owners
    assert sorted(specs["customers"].tags) == ["dagster/kind/dbt", "dagster/kind/duckdb", "daily"] and specs["customers"].kinds == {"dbt", "duckdb"}
    assert specs["customers"].description.startswith("고객별 주문 집계\n\n#### Raw SQL:") and len(specs["customers"].code_version) == 40   # 설명 + SQL, 코드 버전은 dbt 의 checksum(sha1)
    meta = specs["customers"].metadata
    assert meta["dagster/table_name"] == "dbt.main.customers" and meta["dagster-dbt/materialization_type"] == "table" and meta["dagster_dbt/unique_id"] == "model.learn_dagster_dbt.customers"
    assert [(c.name, c.type, c.description) for c in meta["dagster/column_schema"].columns] == [("customer_id", "integer", "고객 id"), ("paid_amount", "double", "")]   # yml 의 columns
    assert meta["dagster/code_references"].code_references[0].file_path.endswith("dbt_project/models/marts/customers.sql")   # enable_code_references
    assert sorted((c.asset_key.to_user_string(), c.name) for c in A.check_specs) == [
        ("customers", "assert_paid_amount_nonnegative"), ("customers", "not_null_customers_customer_id"), ("customers", "unique_customers_customer_id"),
        ("dagster/raw_events", "source_not_null_dagster_raw_events_event_id"), ("order_summary", "accepted_values_order_summary_status__paid__refunded")]   # generic/singular/source 테스트 → check
    assert m.raw_events.key.to_user_string() == "dagster/raw_events" and sorted(k.to_user_string() for k in m.ch14_dbt_incremental.keys) == ["daily_events"]
    assert (m.ch14_daily_schedule.cron_schedule, m.ch14_daily_schedule.job.name) == ("0 7 * * *", "ch14_daily_dbt_job")


def test_selection_and_custom_translator(m, resources):
    defs = dg.Definitions(assets=[m.ch14_dbt, m.raw_events, m.ch14_top_customer], resources=resources)
    graph = defs.resolve_asset_graph()
    resolve = lambda sel: sorted(k.to_user_string() for k in build_dbt_asset_selection([m.ch14_dbt], dbt_select=sel).resolve(graph))
    assert resolve("tag:daily") == ["customers", "order_summary"] and resolve("stg_orders+") == ["customers", "order_summary", "stg_orders"]   # dbt 셀렉터 문법 그대로

    class Prefixed(DagsterDbtTranslator):
        def get_asset_key(self, props):
            return super().get_asset_key(props).with_prefix("warehouse")

        def get_group_name(self, props):
            return "ch14_custom"

    @dbt_assets(manifest=m.dbt_project.manifest_path, dagster_dbt_translator=Prefixed(), name="prefixed")
    def prefixed(context, dbt: DbtCliResource): ...                                                       # dbt 인자에 타입이 없으면 asset 입력으로 오해한다

    assert sorted(k.to_user_string() for k in prefixed.keys)[:3] == ["warehouse/customers", "warehouse/daily_events", "warehouse/order_summary"]
    assert {s.group_name for s in prefixed.specs} == {"ch14_custom"} and [d.to_user_string() for d in prefixed.asset_deps[dg.AssetKey(["warehouse", "stg_events"])]] == ["warehouse/dagster/raw_events"]   # source 키도 바뀐다


def test_build_streams_materializations_and_checks(m, resources, instance):
    r = dg.materialize([m.ch14_dbt, m.raw_events, m.ch14_top_customer], resources=resources, instance=instance)
    assert r.success and [e.step_key for e in r.all_events if e.event_type_value == "STEP_START"] == ["dagster__raw_events", "ch14_dbt", "ch14_top_customer"]   # Dagster asset → dbt → Dagster asset
    assert [e.asset_key.to_user_string() for e in r.get_asset_materialization_events()] == ["dagster/raw_events", "raw_customers", "raw_orders", "stg_customers", "stg_orders", "stg_events", "customers", "order_summary", "ch14_top_customer"]
    assert r.output_for_node("ch14_top_customer") == "Ann"
    cust = next(e for e in r.get_asset_materialization_events() if e.asset_key.path == ["customers"]).materialization.metadata
    assert sorted(cust) == ["Execution Duration", "invocation_id", "status", "unique_id"] and cust["status"].value == "success"   # 기본 materialization 메타데이터는 run_results 요약
    checks = {e.check_name: (e.passed, e.severity.value, e.metadata["dagster_dbt/failed_row_count"].value) for e in r.get_asset_check_evaluations()}
    assert checks == {"assert_paid_amount_nonnegative": (True, "ERROR", 0), "not_null_customers_customer_id": (True, "ERROR", 0), "unique_customers_customer_id": (True, "ERROR", 0),
                      "source_not_null_dagster_raw_events_event_id": (True, "ERROR", 0), "accepted_values_order_summary_status__paid__refunded": (False, "WARN", 1)}   # dbt severity warn → WARN, 실패해도 run 성공
    assert dbt_commands(instance, r.run_id) == ["Running dbt command: `dbt build --select fqn:* --exclude tag:incremental`."]


def test_subset_selects_only_requested_models(m, resources, instance):
    customers = get_asset_key_for_model([m.ch14_dbt], "customers")
    r = dg.materialize([m.ch14_dbt, m.raw_events, m.ch14_top_customer], resources=resources, instance=instance, selection=[customers])
    assert r.success and [e.asset_key.to_user_string() for e in r.get_asset_materialization_events()] == ["customers"]
    assert sorted(e.check_name for e in r.get_asset_check_evaluations()) == ["assert_paid_amount_nonnegative", "not_null_customers_customer_id", "unique_customers_customer_id"]   # 그 모델의 테스트만
    assert dbt_commands(instance, r.run_id) == ["Running dbt command: `dbt build --select learn_dagster_dbt.marts.customers --exclude tag:incremental`."]   # 선택을 dbt --select 로 번역
    r = dg.materialize([m.ch14_dbt, m.raw_events], resources=resources, instance=instance, selection=[customers], run_config=dg.RunConfig({"ch14_dbt": m.DbtConfig(full_refresh=True)}))
    assert dbt_commands(instance, r.run_id) == ["Running dbt command: `dbt build --full-refresh --select learn_dagster_dbt.marts.customers --exclude tag:incremental`."]


def test_incremental_model_as_partitioned_asset(m, resources, instance, dbt_db):
    r = dg.materialize([m.ch14_dbt_incremental], resources=resources, instance=instance, partition_key="2024-03-02")
    assert r.success and dbt_commands(instance, r.run_id) == ['Running dbt command: `dbt build --vars {"start_date": "2024-03-02", "end_date": "2024-03-03"} --select tag:incremental`.']
    with duckdb.connect(dbt_db) as con:
        assert con.execute("select count(*) from main.daily_events").fetchone() == (4,)                # 첫 실행은 테이블이 없어 is_incremental() 이 거짓 → 전체 적재
    r = dg.materialize([m.ch14_dbt_incremental], resources=resources, instance=instance, partition_key="2024-03-03")
    assert r.get_asset_materialization_events()[0].partition == "2024-03-03"
    with duckdb.connect(dbt_db) as con:
        assert con.execute("select count(*) from main.daily_events").fetchone() == (4,)                # unique_key 머지라 중복 없음


def test_direct_cli_and_artifacts(m, resources):
    dbt = resources["dbt"]
    assert (dbt.project_dir, dbt.profiles_dir, dbt.target) == (str(m.dbt_project.project_dir), str(m.dbt_project.project_dir), None)
    inv = dbt.cli(["run", "--select", "customers"], manifest=m.dbt_project.manifest_path).wait()         # context 없이도 실행 가능
    assert inv.is_successful() and inv.dbt_command == "dbt run --select customers"
    assert [(x["unique_id"], x["status"]) for x in inv.get_artifact("run_results.json")["results"]] == [("model.learn_dagster_dbt.customers", "success")]
    assert inv.get_artifact("manifest.json")["metadata"]["project_name"] == "learn_dagster_dbt"


def test_fetch_row_counts_and_column_metadata_last(m, resources, instance):
    """어댑터 연결이 프로세스에 남으므로 마지막에 돈다 (이후 duckdb.connect 가 configuration 충돌로 실패한다)."""
    keys = [get_asset_key_for_model([m.ch14_dbt], n) for n in ("customers", "stg_orders")]
    r = dg.materialize([m.ch14_dbt, m.raw_events], resources=resources, instance=instance, selection=keys, run_config=dg.RunConfig({"ch14_dbt": m.DbtConfig(fetch_metadata=True)}))
    mats = {e.asset_key.to_user_string(): e.materialization.metadata for e in r.get_asset_materialization_events()}
    assert r.success and mats["customers"]["dagster/row_count"].value == 3 and mats["customers"]["dagster/storage_kind"].value == "duckdb"
    assert [(c.name, c.type) for c in mats["customers"]["dagster/column_schema"].value.columns] == [("customer_id", "INTEGER"), ("name", "character varying(256)"), ("order_count", "BIGINT"), ("paid_amount", "DOUBLE")]   # DB 에서 읽은 실제 스키마 (yml 에 없는 열도)
    lineage = mats["customers"]["dagster/column_lineage"].value.deps_by_column
    assert [(d.asset_key.to_user_string(), d.column_name) for d in lineage["name"]] == [("stg_customers", "name")] and "dagster/row_count" not in mats["stg_orders"]   # view 는 row count 없음
    with pytest.raises(duckdb.ConnectionException, match="different configuration"):
        duckdb.connect(os.environ["LEARN_DAGSTER_DBT_DB"])
