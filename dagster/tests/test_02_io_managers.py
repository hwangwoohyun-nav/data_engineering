"""notes/02-io-managers.md 의 증거. 기본 파일시스템/메모리/DuckDB/커스텀 IO manager 와 IO manager 를 안 쓰는 길."""
import duckdb
import dagster as dg
import pandas as pd
import pytest
from dagster_duckdb_pandas import DuckDBPandasIOManager

from .conftest import chapter

m = chapter("02_io_managers.io_managers")
res = chapter("02_io_managers.resources")
ASSETS = [m.ch02_numbers, m.ch02_doubled, m.ch02_events, m.ch02_event_ids, m.raw_sales, m.clean_sales, m.sales_summary, m.sales_by_sql, m.ch02_sql_check]


def mats(result):
    return {e.event_specific_data.materialization.asset_key.to_user_string(): e.event_specific_data.materialization
            for e in result.get_asset_materialization_events()}


def loaded_inputs(result):
    return {(e.step_key, e.event_specific_data.input_name): {k: getattr(v, "value", v) for k, v in (e.event_specific_data.metadata or {}).items()}
            for e in result.all_events if e.event_type_value == "LOADED_INPUT"}


@pytest.fixture(scope="module")
def base(tmp_path_factory):
    return tmp_path_factory.mktemp("ch02")


@pytest.fixture(scope="module")
def resources(base):
    return res.resources_for(base)


@pytest.fixture(scope="module")
def result(instance, resources):
    return dg.materialize(ASSETS, resources=resources, instance=instance)


def tables(base):
    con = duckdb.connect(str(base / "learn.duckdb"), read_only=True)
    try:
        return con.execute("select table_schema, table_name from information_schema.tables order by 1, 2").fetchall()
    finally:
        con.close()


# ---- 기본 FilesystemIOManager ----
def test_default_io_manager_pickles_under_instance_storage_by_asset_key(result, instance):
    ms = mats(result)
    root = instance.root_directory
    assert ms["ch02_numbers"].metadata["path"].value == f"{root}/storage/ch02_numbers"
    assert ms["ch02_doubled"].metadata["path"].value == f"{root}/storage/ch02_doubled"
    assert result.asset_value("ch02_doubled") == [2, 4, 6]


def test_load_asset_value_reads_through_io_manager_outside_a_run(result, instance, resources):
    D = dg.Definitions(assets=ASSETS, resources=resources)
    assert D.load_asset_value("ch02_doubled", instance=instance) == [2, 4, 6]
    assert D.load_asset_value("ch02_event_ids", instance=instance) == [1, 2]               # 커스텀 IO manager 도 같은 길
    assert D.load_asset_value(["ch02", "clean_sales"], instance=instance).shape == (3, 3)   # DuckDB 도


def test_rerun_overwrites_the_single_unpartitioned_file(instance, resources):
    @dg.asset
    def ch02_counter():
        return 1

    dg.materialize([ch02_counter], instance=instance)
    second = dg.materialize([ch02_counter], instance=instance)
    assert second.asset_value("ch02_counter") == 1
    storage = __import__("pathlib").Path(instance.root_directory) / "storage"
    assert [p.name for p in storage.iterdir() if p.name == "ch02_counter"] == ["ch02_counter"]


def test_ephemeral_materialize_storage_is_deleted_after_the_run():
    r = dg.materialize([m.ch02_numbers])
    path = mats(r)["ch02_numbers"].metadata["path"].value
    assert path.startswith("/tmp/") and not __import__("os").path.exists(path)


# ---- 커스텀 IO manager 와 context ----
def test_custom_io_manager_sees_definition_metadata_and_runtime_output_metadata(result, base):
    ms = mats(result)
    assert ms["ch02_events"].metadata["json_path"].value == f"{base}/json/events_v2.json"        # 정의 메타데이터 table_name 으로 경로
    assert ms["ch02_events"].metadata["runtime_meta_seen"].value == {"rows": 2}                   # asset 의 add_output_metadata 가 보인다
    assert ms["ch02_events"].metadata["rows"].value == 2
    assert ms["ch02_event_ids"].metadata["json_path"].value == f"{base}/json/ch02_event_ids.json"


def test_load_input_context_distinguishes_downstream_in_metadata_from_upstream_definition_metadata(result):
    li = loaded_inputs(result)[("ch02_event_ids", "ch02_events")]
    assert li["downstream_in_meta"] == {"want": "ids"}                 # context.definition_metadata == AssetIn(metadata=)
    assert li["upstream_def_meta"] == {"table_name": "events_v2"}      # context.upstream_output.definition_metadata
    assert li["want"] == "ids"                                         # AssetIn 메타데이터는 LOADED_INPUT 이벤트에도 붙는다


def test_handle_output_is_called_for_untyped_none_but_not_for_none_annotation_or_materialize_result():
    calls = []

    class Rec(dg.IOManager):
        def handle_output(self, context, obj):
            calls.append((context.asset_key.to_user_string(), obj, context.dagster_type.display_name))

        def load_input(self, context):
            return "loaded"

    @dg.asset
    def ch02_none_untyped():
        pass

    @dg.asset
    def ch02_none_typed() -> None:
        pass

    @dg.asset
    def ch02_mr() -> dg.MaterializeResult:
        return dg.MaterializeResult()

    @dg.asset
    def ch02_arg(ch02_none_untyped):
        return ch02_none_untyped

    assert dg.materialize([ch02_none_untyped, ch02_none_typed, ch02_mr, ch02_arg], resources={"io_manager": Rec()}).success
    assert calls == [("ch02_none_untyped", None, "Any"), ("ch02_arg", "loaded", "Any")]


def test_io_manager_key_must_be_provided_and_input_manager_key_overrides_loading(instance):
    @dg.asset(io_manager_key="nope")
    def ch02_orphan():
        return 1

    with pytest.raises(dg.DagsterInvalidDefinitionError, match="io manager with key 'nope' required by output 'result' of op 'ch02_orphan'"):
        dg.materialize([ch02_orphan])

    class Loader(dg.IOManager):
        def handle_output(self, context, obj):
            raise AssertionError("never stores")

        def load_input(self, context):
            return "from-loader"

    @dg.asset(ins={"ch02_numbers": dg.AssetIn(input_manager_key="loader")})
    def ch02_via_loader(ch02_numbers):
        return ch02_numbers

    r = dg.materialize([m.ch02_numbers, ch02_via_loader], selection=[ch02_via_loader], resources={"loader": Loader()}, instance=instance)
    assert r.asset_value("ch02_via_loader") == "from-loader"


def test_in_memory_io_manager_is_scoped_to_one_run():
    mem = dg.InMemoryIOManager()

    @dg.asset
    def ch02_m1():
        return 5

    @dg.asset
    def ch02_m2(ch02_m1):
        return ch02_m1 + 1

    assert dg.materialize([ch02_m1, ch02_m2], resources={"io_manager": mem}).asset_value("ch02_m2") == 6
    with pytest.raises(KeyError):                      # 다른 run 에서 저장한 값은 (run_id 가 키라) 못 찾는다
        dg.materialize([ch02_m1, ch02_m2], selection=[ch02_m2], resources={"io_manager": mem})
    with pytest.raises(dg.DagsterInvariantViolationError, match="step_key"):
        dg.Definitions(assets=[ch02_m1], resources={"io_manager": mem}).load_asset_value("ch02_m1")


def test_output_object_carries_metadata_with_value():
    @dg.asset
    def ch02_out():
        return dg.Output(7, metadata={"m": 1})

    r = dg.materialize([ch02_out])
    assert r.asset_value("ch02_out") == 7 and mats(r)["ch02_out"].metadata["m"].value == 1


# ---- DuckDB IO manager ----
def test_duckdb_io_manager_maps_key_prefix_to_schema_and_metadata_schema_wins(result, base):
    assert tables(base) == [("ch02", "clean_sales"), ("ch02", "raw_sales"), ("ch02", "sales_by_sql"), ("ch02_reports", "sales_summary")]
    md = {k: getattr(v, "value", v) for k, v in mats(result)["ch02/raw_sales"].metadata.items()}
    assert md["dagster/row_count"] == 3 and md["dagster/storage_kind"] == "duckdb"
    assert md["Query"] == "SELECT * FROM ch02.raw_sales"
    assert [c.name for c in md["dataframe_columns"].columns] == ["id", "owner", "amount"]
    assert md["dagster/table_name"].endswith("learn.duckdb.ch02.raw_sales")


def test_duckdb_columns_metadata_loads_a_subset_and_result_values_round_trip(result):
    assert loaded_inputs(result)[("sales_summary", "clean_sales")] == {"columns": ["owner", "amount"]}
    assert result.asset_value(["sales_summary"]).to_dict("records") == [{"owner": "a", "amount": 15.0}, {"owner": "b", "amount": 0.0}]


def test_duckdb_io_manager_resource_schema_overrides_key_prefix_but_not_metadata(tmp_path):
    io = DuckDBPandasIOManager(database=str(tmp_path / "sch.duckdb"), schema="from_resource")

    @dg.asset(key_prefix=["from_prefix"])
    def ch02_t1() -> pd.DataFrame:
        return pd.DataFrame({"a": [1]})

    @dg.asset(key_prefix=["from_prefix"], metadata={"schema": "from_meta"})
    def ch02_t2() -> pd.DataFrame:
        return pd.DataFrame({"a": [1]})

    @dg.asset(key_prefix=["s1", "s2"])
    def ch02_t3() -> pd.DataFrame:
        return pd.DataFrame({"a": [1]})

    assert dg.materialize([ch02_t1, ch02_t2, ch02_t3], resources={"io_manager": io}).success
    con = duckdb.connect(str(tmp_path / "sch.duckdb"), read_only=True)
    got = dict(con.execute("select table_name, table_schema from information_schema.tables").fetchall())
    con.close()
    assert got == {"ch02_t1": "from_resource", "ch02_t2": "from_meta", "ch02_t3": "from_resource"}

    io2 = DuckDBPandasIOManager(database=str(tmp_path / "sch2.duckdb"))                  # schema 설정이 없을 때만 prefix 의 마지막 세그먼트
    dg.materialize([ch02_t1, ch02_t3], resources={"io_manager": io2})
    con = duckdb.connect(str(tmp_path / "sch2.duckdb"), read_only=True)
    got = dict(con.execute("select table_name, table_schema from information_schema.tables").fetchall())
    con.close()
    assert got == {"ch02_t1": "from_prefix", "ch02_t3": "s2"}


def test_duckdb_io_manager_only_handles_dataframes_and_untyped_inputs_load_as_dataframe(tmp_path):
    io = DuckDBPandasIOManager(database=str(tmp_path / "t.duckdb"))

    @dg.asset
    def ch02_int() -> int:
        return 1

    with pytest.raises(Exception, match="DuckDBIOManager does not have a handler for type '<class 'int'>'"):
        dg.materialize([ch02_int], resources={"io_manager": io})

    @dg.asset
    def ch02_untyped():
        return pd.DataFrame({"a": [1]})

    @dg.asset
    def ch02_untyped_down(ch02_untyped) -> pd.DataFrame:
        return pd.DataFrame({"t": [type(ch02_untyped).__name__]})

    r = dg.materialize([ch02_untyped, ch02_untyped_down], resources={"io_manager": io})
    assert r.asset_value("ch02_untyped_down")["t"][0] == "DataFrame"
    con = duckdb.connect(str(tmp_path / "t.duckdb"), read_only=True)
    assert con.execute("select distinct table_schema from information_schema.tables").fetchall() == [("public",)]   # 기본 스키마
    con.close()


def test_rerun_replaces_the_duckdb_table_instead_of_appending(instance, resources, base, result):
    dg.materialize([m.raw_sales], resources=resources, instance=instance)
    con = duckdb.connect(str(base / "learn.duckdb"), read_only=True)
    assert con.execute("select count(*) from ch02.raw_sales").fetchone() == (3,)
    con.close()


# ---- IO manager 없이: 리소스로 직접 SQL ----
def test_sql_asset_writes_table_itself_and_downstream_reads_via_deps(result, base):
    assert mats(result)["ch02/sales_by_sql"].metadata["dagster/row_count"].value == 2
    assert "path" not in mats(result)["ch02/sales_by_sql"].metadata        # MaterializeResult: IO manager 미경유
    assert result.asset_value("ch02_sql_check") == 3


def test_duckdb_replacement_scan_turns_a_missing_table_into_a_python_variable_error(tmp_path):
    """같은 이름의 파이썬 변수(asset 객체) 가 있으면 '없는 테이블' 이 아니라 '대체 스캔 불가' 오류가 난다 → deps 순서가 틀렸을 때 보는 메시지."""
    clean_sales = m.clean_sales  # noqa: F841  (지역 변수로도 같은 일이 난다)
    con = duckdb.connect(str(tmp_path / "r.duckdb"))
    with pytest.raises(duckdb.InvalidInputException, match='Python Object "clean_sales" of type "AssetsDefinition".*not suitable for replacement scans'):
        con.execute("select * from clean_sales")
    with pytest.raises(duckdb.CatalogException, match="Table with name no_such_table does not exist"):
        con.execute("select * from no_such_table")
    con.close()
